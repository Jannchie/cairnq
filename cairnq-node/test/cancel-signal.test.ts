/**
 * A cancel request reaches the handler as a signal, not only as an answer to a
 * question it has to keep asking.
 *
 * The worker already learns of a cancel on every heartbeat — the flag rides back
 * on the write that renews the lease. What was missing is the last step: telling
 * the handler. `ctx.signal` used to abort for a lost lease alone, so a handler
 * blocked in a long `fetch` found out about a cancel only when the fetch ended.
 *
 * The Python twin (tests/test_cancel_signal.py) asserts the same behaviors.
 */

import { beforeEach, expect, it } from "vitest";

import { type CairnQ, LostLease, TaskCanceled } from "../src/index.js";
import { TaskContext } from "../src/context.js";
import { describeBackends } from "./backends.js";
import { allTerminal, waitFor } from "./helpers.js";

let client: CairnQ;

/** Resolves with the signal's reason when it aborts, or null after `ms`. */
function aborted(signal: AbortSignal, ms: number): Promise<unknown> {
  return new Promise((resolve) => {
    const timer = setTimeout(() => resolve(null), ms);
    signal.addEventListener("abort", () => {
      clearTimeout(timer);
      resolve(signal.reason);
    });
  });
}

async function claimContext(): Promise<TaskContext> {
  const [claimed] = await client.store.claim({
    queues: ["default"],
    workerId: "w1",
    leaseMs: 5_000,
  });
  return new TaskContext(client.store, claimed, "w1", 5_000);
}

describeBackends("cancel signal", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("aborts ctx.signal when a cancel is requested while the handler runs", async () => {
    // A 300ms lease beats every 100ms: the handler asks nothing and writes
    // nothing, so the heartbeat is the only way it can find out.
    const worker = backend.worker({ pollIntervalMs: 20, leaseMs: 300 });
    let started = false;
    let reason: unknown;
    let seen: { cancelRequested: boolean; lostLease: boolean } | undefined;

    worker.task("job", async (ctx) => {
      started = true;
      reason = await aborted(ctx.signal, 3_000);
      seen = { cancelRequested: ctx.cancelRequested, lostLease: ctx.lostLease };
      return { finished: "anyway" };
    });

    const task = await client.submit("job", {});
    await worker.background(async () => {
      await waitFor(() => started);
      await client.cancel(task.id);
      await waitFor(() => allTerminal(client, [task.id]), 5_000);
    });

    expect(reason).toBeInstanceOf(TaskCanceled);
    expect((reason as TaskCanceled).taskId).toBe(task.id);
    expect(seen).toEqual({ cancelRequested: true, lostLease: false });
    const after = (await client.get(task.id))!;
    expect(after.status).toBe("canceled");
    expect(after.result).toBeNull();
  });

  it("finalizes as canceled, without a retry, when the abort makes the handler throw", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, leaseMs: 300 });
    let calls = 0;

    // What a `fetch(url, { signal: ctx.signal })` does: reject with the reason.
    worker.task("job", async (ctx) => {
      calls++;
      await new Promise((_, reject) =>
        ctx.signal.addEventListener("abort", () => reject(ctx.signal.reason)),
      );
    });

    const task = await client.submit("job", {});
    await worker.background(async () => {
      await waitFor(() => calls === 1);
      await client.cancel(task.id);
      await waitFor(() => allTerminal(client, [task.id]), 5_000);
    });

    const after = (await client.get(task.id))!;
    expect(after.status).toBe("canceled");
    expect(after.attempt).toBe(1);
    expect(calls).toBe(1);
  });

  it("turns cancelRequested true and aborts on the first read or write that sees the request", async () => {
    const first = await client.submit("job", {});
    const asked = await claimContext();
    expect(asked.cancelRequested).toBe(false);
    expect(asked.signal.aborted).toBe(false);
    expect(await asked.canceled()).toBe(false);

    await client.cancel(first.id);
    // Known only to the database until something looks.
    expect(asked.cancelRequested).toBe(false);
    expect(await asked.canceled()).toBe(true);
    expect(asked.cancelRequested).toBe(true);
    expect(asked.signal.reason).toBeInstanceOf(TaskCanceled);

    const second = await client.submit("job", {});
    const wrote = await claimContext();
    await client.cancel(second.id);
    await wrote.progress(0.5);
    expect(wrote.cancelRequested).toBe(true);
    expect(wrote.signal.reason).toBeInstanceOf(TaskCanceled);
    expect(wrote.lostLease).toBe(false);
  });

  it("keeps the reason the signal first aborted for", async () => {
    await client.submit("job", {});
    const lostFirst = await claimContext();
    lostFirst.markLeaseLost();
    lostFirst.observeCancel(true);
    expect(lostFirst.signal.reason).toBeInstanceOf(LostLease);
    expect(lostFirst.cancelRequested).toBe(true);

    await client.submit("job", {});
    const canceledFirst = await claimContext();
    canceledFirst.observeCancel(true);
    canceledFirst.markLeaseLost();
    expect(canceledFirst.signal.reason).toBeInstanceOf(TaskCanceled);
    expect(canceledFirst.lostLease).toBe(true);
  });
});
