/**
 * Who is there to run a task.
 *
 * A queued task looks the same with no worker handling its name as with every
 * such worker busy. Workers therefore report themselves — the queues they claim
 * from, the names they handle — and three things read that:
 *
 *  - `listWorkers()`: the workers running right now;
 *  - `hasWorker(name, { queue })`: whether one of them would run a given task;
 *  - `TaskTimeout.servedBy`, and the message built from it: a wait that timed
 *    out on a queued task says which of the two it was.
 *
 * The statements themselves — what a report writes, when it lapses, what the
 * sweep removes — are pinned for both SDKs by the conformance scenarios
 * (worker_presence*.json). What is here is the worker's own beat and the
 * client's errors.
 *
 * The Python twin (tests/test_worker_presence.py) asserts the same behaviors.
 */

import { beforeEach, expect, it } from "vitest";

import { type CairnQ, TaskTimeout, Worker } from "../src/index.js";
import { describeBackends } from "./backends.js";
import { sleep, waitFor } from "./helpers.js";

let client: CairnQ;

/** Resolves once `worker` is listed, with its entry. */
async function listed(worker: Worker) {
  await waitFor(async () => (await client.listWorkers()).some((w) => w.worker_id === worker.workerId));
  const found = (await client.listWorkers()).find((w) => w.worker_id === worker.workerId);
  // waitFor gives up without throwing: a worker that never showed up fails here.
  expect(found, `worker ${worker.workerId} was never listed`).toBeDefined();
  return found!;
}

async function timeoutOf(wait: Promise<unknown>): Promise<TaskTimeout> {
  const err = await wait.then(
    () => null,
    (e) => e,
  );
  expect(err).toBeInstanceOf(TaskTimeout);
  return err as TaskTimeout;
}

describeBackends("worker presence", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("lists a worker while it runs and delists it when it stops", async () => {
    const worker = backend.worker({ queues: ["q1", "q2"], pollIntervalMs: 20 });
    worker.task("a", async () => ({}));
    worker.task("b", async () => ({}));

    expect(await client.listWorkers()).toEqual([]);
    expect(await client.hasWorker("a")).toBe(false);

    await worker.background(async () => {
      const info = await listed(worker);
      expect(info.queues).toEqual(["q1", "q2"]);
      expect([...info.names].sort()).toEqual(["a", "b"]);
      expect(info.alive_until_ms).toBeGreaterThan(info.heartbeat_at_ms);
      expect(info.heartbeat_at_ms).toBeGreaterThanOrEqual(info.started_at_ms);

      expect(await client.hasWorker("a")).toBe(true);
      expect(await client.hasWorker("b", { queue: "q2" })).toBe(true);
      expect(await client.hasWorker("a", { queue: "elsewhere" })).toBe(false);
      expect(await client.hasWorker("c")).toBe(false);
    });

    // Stopped cleanly: gone at once, not after its last report runs out.
    expect(await client.listWorkers()).toEqual([]);
    expect(await client.hasWorker("a")).toBe(false);
  });

  it("is listed before it claims its first task", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    let seen: boolean | null = null;
    worker.task("job", async () => {
      seen = await client.hasWorker("job");
      return {};
    });
    await worker.background(async () => {
      await client.call("job", {}, { timeoutMs: 5_000 });
    });
    expect(seen).toBe(true);
  });

  it("keeps reporting on its interval", async () => {
    // An interval long enough that a busy machine does not let a report lapse
    // between two beats: the worker would be listed anew, with a new start.
    const worker = backend.worker({ pollIntervalMs: 20, presenceIntervalMs: 200 });
    worker.task("job", async () => ({}));
    await worker.background(async () => {
      const first = await listed(worker);
      // A report stands for three intervals.
      expect(first.alive_until_ms - first.heartbeat_at_ms).toBe(600);
      await waitFor(async () => (await listed(worker)).heartbeat_at_ms > first.heartbeat_at_ms);
      const later = await listed(worker);
      expect(later.started_at_ms).toBe(first.started_at_ms);
      expect(later.alive_until_ms).toBeGreaterThan(first.alive_until_ms);
    });
  });

  it("reports a handler registered after it started", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, presenceIntervalMs: 40 });
    worker.task("early", async () => ({}));
    await worker.background(async () => {
      await listed(worker);
      expect(await client.hasWorker("late")).toBe(false);
      worker.task("late", async () => ({}));
      await waitFor(() => client.hasWorker("late"));
      expect(await client.hasWorker("late")).toBe(true);
    });
  });

  it("delists a run that fails at once", async () => {
    // Failed, not stopped: it still takes its row away instead of leaving it
    // to lapse.
    const worker = backend.worker({ pollIntervalMs: 20, presenceIntervalMs: 60_000 });
    worker.task("job", async () => ({}));
    (worker as unknown as { idle: () => Promise<void> }).idle = async () => {
      await listed(worker);
      throw new Error("boom");
    };

    await expect(worker.run()).rejects.toThrow("boom");
    expect(await client.listWorkers()).toEqual([]);
    await worker.close();
  });

  it("stops listing a worker that died, and a running worker removes what it left", async () => {
    // A worker that died without saying so: one report, then nothing.
    await client.store.workerBeat({
      workerId: "died",
      queues: ["default"],
      names: ["job"],
      ttlMs: 80,
    });
    expect(await client.hasWorker("job")).toBe(true);
    await sleep(250);
    expect(await client.hasWorker("job")).toBe(false);
    expect(await client.listWorkers()).toEqual([]);

    const worker = backend.worker({ pollIntervalMs: 20 });
    worker.task("other", async () => ({}));
    await worker.background(async () => {
      await listed(worker);
      // Its own report swept the lapsed row: nothing is left to remove.
      expect(await client.store.workerGone()).toEqual([]);
    });
  });

  it("is not listed with presenceIntervalMs 0, and runs tasks all the same", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, presenceIntervalMs: 0 });
    let listedDuringRun: number | null = null;
    worker.task("job", async () => {
      listedDuringRun = (await client.listWorkers()).length;
      return { ok: true };
    });
    await worker.background(async () => {
      expect(await client.call("job", {}, { timeoutMs: 5_000 })).toEqual({ ok: true });
    });
    expect(listedDuringRun).toBe(0);
  });

  it("refuses a negative presenceIntervalMs", () => {
    expect(() => backend.worker({ presenceIntervalMs: -1 })).toThrow(/presenceIntervalMs/);
  });

  it("refuses an interval longer than a timer can wait", () => {
    // Node runs such a timer after 1 ms: a report every millisecond.
    expect(() => backend.worker({ presenceIntervalMs: 2 ** 31 })).toThrow(/presenceIntervalMs/);
  });

  it("hands a report that failed to onError and loses no task over it", async () => {
    const reported: { err: unknown; phase: string }[] = [];
    const worker = backend.worker({
      pollIntervalMs: 20,
      presenceIntervalMs: 30,
      onError: (err, info) => reported.push({ err, phase: info.phase }),
    });
    worker.task("job", async () => ({ ok: true }));
    const store = (worker as unknown as { store: CairnQ["store"] }).store;
    store.workerBeat = async () => {
      throw new Error("no room for the report");
    };

    await worker.background(async () => {
      expect(await client.call("job", {}, { timeoutMs: 5_000 })).toEqual({ ok: true });
      await waitFor(() => reported.length >= 2);
    });

    expect(reported.every((r) => r.phase === "presence")).toBe(true);
    expect(String(reported[0].err)).toContain("no room for the report");
    expect(await client.listWorkers()).toEqual([]);
  });

  it("says nobody is there when a wait times out on a task no worker handles", async () => {
    const task = await client.submit("job", {});
    const err = await timeoutOf(client.wait(task.id, { timeoutMs: 80, pollMs: 20 }));
    expect(err.servedBy).toBe(0);
    expect(err.message).toContain("never claimed by a worker");
    expect(err.message).toContain(
      "no running worker reports a handler for 'job' on queue 'default'",
    );
  });

  it("does not count a worker on another queue, or one without the handler", async () => {
    const elsewhere = backend.worker({ queues: ["elsewhere"], pollIntervalMs: 20 });
    elsewhere.task("job", async () => ({}));
    const other = backend.worker({ pollIntervalMs: 20 });
    other.task("something-else", async () => ({}));

    await elsewhere.background(async () => {
      await other.background(async () => {
        await listed(elsewhere);
        await listed(other);
        const task = await client.submit("job", {});
        const err = await timeoutOf(client.wait(task.id, { timeoutMs: 80, pollMs: 20 }));
        expect(err.servedBy).toBe(0);
      });
    });
  });

  it("says the workers are busy when one handles the name but has not got to the task", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const worker = backend.worker({ concurrency: 1, pollIntervalMs: 20 });
    worker.task("job", async () => {
      await gate;
      return {};
    });

    await worker.background(async () => {
      const first = await client.submit("job", {});
      await waitFor(async () => (await client.get(first.id))!.status === "running");
      const behind = await client.submit("job", {});

      const err = await timeoutOf(client.wait(behind.id, { timeoutMs: 80, pollMs: 20 }));
      expect(err.servedBy).toBe(1);
      expect(err.message).toContain(
        "1 running worker(s) report a handler for 'job' on queue 'default'",
      );
      expect(err.message).toContain("busy");

      // A task that is running was claimed: there is nothing to explain.
      const running = await timeoutOf(client.wait(first.id, { timeoutMs: 80, pollMs: 20 }));
      expect(running.servedBy).toBeNull();
      expect(running.message).toContain("still running");

      release();
      await client.wait(behind.id, { timeoutMs: 5_000 });
    });
  });

  it("explains a timeout from call and from a wait by key too", async () => {
    const called = await timeoutOf(client.call("job", {}, { timeoutMs: 80, pollMs: 20 }));
    expect(called.servedBy).toBe(0);

    await client.submit("job", {}, { key: "k" });
    const keyed = await timeoutOf(client.waitByKey("k", { timeoutMs: 80, pollMs: 20 }));
    expect(keyed.servedBy).toBe(0);
    expect(keyed.message).toContain("key k did not finish");
    expect(keyed.message).toContain("no running worker reports a handler for 'job'");
  });

  it("explains a timeout a handler gets from waiting on a child", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    let servedBy: number | null | undefined;
    worker.task("parent", async (ctx) => {
      const child = await ctx.submit("orphan", {});
      try {
        await ctx.wait(child.id, { timeoutMs: 80, pollMs: 20 });
      } catch (err) {
        servedBy = (err as TaskTimeout).servedBy;
      }
      return {};
    });
    await worker.background(async () => {
      await client.call("parent", {}, { timeoutMs: 5_000 });
    });
    expect(servedBy).toBe(0);
  });

  it("still times out as a TaskTimeout when the lookup behind the explanation fails", async () => {
    const task = await client.submit("job", {});
    client.store.listWorkers = async () => {
      throw new Error("the lookup failed");
    };
    const err = await timeoutOf(client.wait(task.id, { timeoutMs: 80, pollMs: 20 }));
    expect(err.servedBy).toBeNull();
    expect(err.message).toContain("is a worker running with a handler for 'job'");
  });
});
