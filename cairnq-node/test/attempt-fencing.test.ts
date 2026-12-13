/**
 * Attempt fencing: a write belongs to the attempt that made it.
 *
 * Ownership of a running task is (running, worker_id, attempt). Two things
 * follow, and each is a behavior the lease's clock used to get wrong:
 *
 *   - a lease that ran out is still its attempt's until someone recovers it, so
 *     work that finished late is kept rather than thrown away and redone;
 *   - a worker that lost a task and claimed it again holds it under the same
 *     worker id, and what is left of the first attempt must not be able to write
 *     to the second.
 *
 * The statement-level half is pinned by the conformance scenarios
 * (owned_write_outlives_its_lease, stale_attempt_is_fenced,
 * heartbeat_batch_fences_per_row); this file pins that the context and the
 * worker actually name their attempt. The Python twin
 * (tests/test_attempt_fencing.py) asserts the same behaviors.
 */

import { beforeEach, expect, it, vi } from "vitest";

import { type CairnQ, LostLease } from "../src/index.js";
import { TaskContext } from "../src/context.js";
import { describeBackends } from "./backends.js";
import { allTerminal, sleep, waitFor } from "./helpers.js";

let client: CairnQ;

/** Hold the event loop: no timer, so no heartbeat, runs until this returns. */
function stall(ms: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

describeBackends("attempt fencing", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("keeps the result of a handler that outlived its lease when nobody recovered the task", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 1, leaseMs: 150 });
    let calls = 0;

    worker.task("job", async () => {
      calls++;
      // Longer than the lease, with the loop held so no heartbeat can renew it:
      // a stalled process, a long GC pause, a laptop that went to sleep.
      stall(400);
      return { done: true };
    });

    const task = await client.submit("job", {});
    await worker.background(async () => {
      await waitFor(() => allTerminal(client, [task.id]), 5_000);
    });

    const after = (await client.get(task.id))!;
    expect(after.status).toBe("succeeded");
    expect(after.result).toEqual({ done: true });
    expect(after.attempt).toBe(1);
    expect(calls).toBe(1);
  });

  it("stops a handler left over from an earlier attempt from finishing the one this worker claimed again", async () => {
    // A lease long enough that the second attempt keeps it on a slow machine:
    // its beats come every 200ms and it is lost only after 600ms without one.
    // At 150ms a stall of a tenth of a second lost it, and the attempt after
    // that one is nobody's to finish here.
    const worker = backend.worker({
      pollIntervalMs: 20,
      concurrency: 2,
      leaseMs: 600,
      onError: () => {},
    });
    // Heartbeats fail until the second attempt starts — a database that was
    // briefly unreachable. The lease runs out under a handler that is still
    // working, and this same worker, with a slot free, claims the task again.
    const store = (worker as any).store;
    const beat = store.heartbeatBatch.bind(store);
    let outage = true;
    vi.spyOn(store, "heartbeatBatch").mockImplementation(async (input: any) => {
      if (outage) throw new Error("connection reset");
      return beat(input);
    });

    const contexts: TaskContext[] = [];
    const gates: Array<() => void> = [];
    worker.task("job", async (ctx) => {
      const n = contexts.push(ctx);
      if (n === 2) outage = false;
      await new Promise<void>((resolve) => gates.push(resolve));
      return { from: n };
    });

    const task = await client.submit("job", {});
    await worker.background(async () => {
      await waitFor(() => contexts.length === 2, 5_000);
      expect(contexts.map((c) => c.attempt)).toEqual([1, 2]);
      // The first handler is told: the next beat does not find its attempt.
      await waitFor(() => contexts[0].lostLease, 2_000);
      gates[0]();
      await sleep(100);
      gates[1]();
      await waitFor(() => allTerminal(client, [task.id]), 5_000);
    });

    const after = (await client.get(task.id))!;
    expect(after.status).toBe("succeeded");
    expect(after.attempt).toBe(2);
    expect(after.result).toEqual({ from: 2 });
    expect(contexts[0].lostLease).toBe(true);
    expect(contexts[1].lostLease).toBe(false);
    // Longer than the waits inside, so that one of them is what fails.
  }, 15_000);

  it("refuses a context's writes once its attempt has been replaced under the same worker id", async () => {
    const task = await client.submit("job", {});
    const claim = (leaseMs: number) =>
      client.store.claim({ queues: ["default"], workerId: "w1", leaseMs });

    const [first] = await claim(50);
    const stale = new TaskContext(client.store, first, "w1", 50);
    await sleep(150);
    const [second] = await claim(5_000);
    const current = new TaskContext(client.store, second, "w1", 5_000);
    expect([first.attempt, second.attempt]).toEqual([1, 2]);

    await expect(stale.progress(0.9)).rejects.toBeInstanceOf(LostLease);
    expect(stale.lostLease).toBe(true);
    // Asked of the database, not of the flag the refusal above just set.
    const untouched = new TaskContext(client.store, first, "w1", 50);
    await expect(untouched.succeed({ from: "stale" })).rejects.toBeInstanceOf(LostLease);
    await expect(
      new TaskContext(client.store, first, "w1", 50).fail(new Error("stale")),
    ).rejects.toBeInstanceOf(LostLease);

    expect((await client.get(task.id))!.progress).toBeNull();
    await current.progress(0.5);
    await current.succeed({ from: "current" });

    const after = (await client.get(task.id))!;
    expect(after.status).toBe("succeeded");
    expect(after.attempt).toBe(2);
    expect(after.result).toEqual({ from: "current" });
    expect(current.lostLease).toBe(false);
  });

  it("lets a context write after its lease ran out, as long as the attempt is still its own", async () => {
    const task = await client.submit("job", {});
    const [claimed] = await client.store.claim({
      queues: ["default"],
      workerId: "w1",
      leaseMs: 50,
    });
    const ctx = new TaskContext(client.store, claimed, "w1", 50);
    await sleep(150);

    await ctx.progress(0.5);
    await ctx.heartbeat();
    expect(ctx.lostLease).toBe(false);
    await ctx.succeed({ late: true });

    const after = (await client.get(task.id))!;
    expect(after.status).toBe("succeeded");
    expect(after.attempt).toBe(1);
    expect(after.result).toEqual({ late: true });
  });
});
