/**
 * Stopping a worker that still has handlers running.
 *
 * `stop()` used to mean one thing — wait for them, however long — and a process
 * killed before that wait ended left its tasks `running` until their leases
 * expired, each charged an attempt it never got to finish. With a grace period
 * the worker instead gives back what it could not finish: the task returns to
 * the queue at once and the interrupted attempt is not counted.
 *
 * The statement itself is pinned by the release_*.json conformance scenarios;
 * what is here is the worker around it. The Python twin
 * (tests/test_graceful_stop.py) asserts the same behaviors.
 */

import { beforeEach, expect, it } from "vitest";

import { type CairnQ, LostLease, type TaskContext } from "../src/index.js";
import type { TaskStore } from "../src/store/base.js";
import { describeBackends } from "./backends.js";
import { allTerminal, sleep, waitFor } from "./helpers.js";

let client: CairnQ;

/** A promise and the function that resolves it. */
function gate(): { wait: Promise<void>; open: () => void } {
  let open!: () => void;
  const wait = new Promise<void>((r) => (open = r));
  return { wait, open };
}

describeBackends("graceful stop", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("releases a task whose handler outlasts the grace period", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, stopGraceMs: 100 });
    const hung = gate();
    let ctx!: TaskContext;
    worker.task("job", async (c) => {
      ctx = c;
      await hung.wait;
      return { late: true };
    });

    // The release names the attempt it gives back: without it the statement
    // checks the worker id alone, which a later attempt under the same id passes.
    const releases: Array<number | undefined> = [];
    const store = (worker as unknown as { store: TaskStore }).store;
    const release = store.release.bind(store);
    store.release = (input) => {
      releases.push(input.attempt);
      return release(input);
    };

    const task = await client.submit("job", {}, { maxAttempts: 1 });
    const stoppedAt = await worker.background(async () => {
      await waitFor(() => ctx !== undefined, 5_000);
      expect(ctx.stopping).toBe(false);
      return Date.now();
    });
    // background() stops the worker with its grace period and returns once the
    // task has been given back — not when the handler ends, which is never.
    expect(Date.now() - stoppedAt).toBeLessThan(2_000);

    const released = (await client.get(task.id))!;
    expect(released.status).toBe("queued");
    expect(released.attempt).toBe(0);
    expect(released.worker_id).toBeNull();
    expect(releases).toEqual([1]);

    // The abandoned handler is cut off like one that hit maxRunMs.
    expect(ctx.stopping).toBe(true);
    expect(ctx.lostLease).toBe(true);
    expect(ctx.signal.aborted).toBe(true);
    await expect(ctx.progress(0.5)).rejects.toBeInstanceOf(LostLease);

    // And when it does return, long after, nothing is settled behind the
    // worker's back.
    hung.open();
    await sleep(50);
    expect((await client.get(task.id))!.status).toBe("queued");
  });

  it("hands a released task to the next worker with its attempts intact", async () => {
    const first = backend.worker({ pollIntervalMs: 20, stopGraceMs: 0 });
    let started = false;
    first.task("job", async () => {
      started = true;
      await new Promise(() => {});
    });
    // One attempt only: the interrupted one must not be the one that counted.
    const task = await client.submit("job", {}, { maxAttempts: 1 });
    await first.background(() => waitFor(() => started, 5_000));

    const second = backend.worker({ pollIntervalMs: 20 });
    second.task("job", async () => ({ ok: true }));
    await second.background(() => waitFor(() => allTerminal(client, [task.id]), 5_000));

    const final = (await client.get(task.id))!;
    expect(final.status).toBe("succeeded");
    expect(final.attempt).toBe(1);
  });

  it("lets a handler that heeds ctx.stopping finish inside the grace period", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, stopGraceMs: 5_000 });
    let started = false;
    worker.task("job", async (ctx) => {
      started = true;
      while (!ctx.stopping) await sleep(10);
      return { stoppedEarly: true };
    });

    const task = await client.submit("job", {});
    await worker.background(() => waitFor(() => started, 5_000));

    const final = (await client.get(task.id))!;
    expect(final.status).toBe("succeeded");
    expect(final.result).toEqual({ stoppedEarly: true });
  });

  it("waits for running handlers without limit when no grace period is given", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    let started = false;
    worker.task("job", async () => {
      started = true;
      await sleep(300);
      return { done: true };
    });

    const task = await client.submit("job", {});
    await worker.background(() => waitFor(() => started, 5_000));

    expect((await client.get(task.id))!.status).toBe("succeeded");
  });

  it("takes the grace period from stop() itself, and lets a later stop shorten it", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    let started = false;
    worker.task("job", async () => {
      started = true;
      await new Promise(() => {});
    });

    const task = await client.submit("job", {});
    const running = worker.run();
    try {
      await waitFor(() => started, 5_000);
      // No grace: this alone would wait for the handler forever.
      worker.stop();
      const outcome = await Promise.race([running.then(() => "returned"), sleep(150)]);
      expect(outcome).toBeUndefined();
      worker.stop({ graceMs: 0 });
      await running;
    } finally {
      worker.stop({ graceMs: 0 });
      await running.catch(() => {});
      await worker.close();
    }

    const released = (await client.get(task.id))!;
    expect(released.status).toBe("queued");
    expect(released.attempt).toBe(0);
  });

  it("releases only what a batch handler had not settled itself", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, stopGraceMs: 50 });
    let settledOne = false;
    worker.task("embed", { batch: 4 }, async (items) => {
      await items[0].succeed({ first: true });
      settledOne = true;
      await new Promise(() => {});
    });

    const ids: string[] = [];
    for (let i = 0; i < 3; i++) ids.push((await client.submit("embed", { i })).id);
    let firstId = "";
    await worker.background(async () => {
      await waitFor(() => settledOne, 5_000);
      const done = (await client.list({ status: "succeeded" })).map((t) => t.id);
      expect(done).toHaveLength(1);
      firstId = done[0];
    });

    for (const id of ids) {
      const task = (await client.get(id))!;
      if (id === firstId) {
        expect(task.status).toBe("succeeded");
      } else {
        expect(task.status).toBe("queued");
        expect(task.attempt).toBe(0);
      }
    }
  });

  it("finalizes a released task as canceled when a cancel was requested", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, stopGraceMs: 50 });
    let started = false;
    worker.task("job", async () => {
      started = true;
      await new Promise(() => {});
    });

    const task = await client.submit("job", {});
    await worker.background(async () => {
      await waitFor(() => started, 5_000);
      await client.cancel(task.id);
    });

    expect((await client.get(task.id))!.status).toBe("canceled");
  });

  it("releases a task claimed as the grace ends without starting its handler", async () => {
    // The stop lands while the claim is in flight and its grace period is
    // already over when the claim returns. The task was claimed, so it has
    // to be given back — and its handler must not run for a task that is.
    const worker = backend.worker({ pollIntervalMs: 20, leaseMs: 60_000, concurrency: 2 });
    const started: string[] = [];
    worker.task("job", async (ctx) => {
      started.push(ctx.taskId);
      await new Promise(() => {});
    });

    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const store = (worker as any).store;
    const claim = store.claimSession.bind(store);
    store.claimSession = async (...args: unknown[]) => {
      const drawn = await claim(...args);
      if (drawn.length) {
        worker.stop({ graceMs: 0 });
        // The grace timer is a macrotask; let it fire before the claim returns.
        await sleep(5);
      }
      return drawn;
    };

    const ids: string[] = [];
    for (let i = 0; i < 2; i++) ids.push((await client.submit("job", {}, { maxAttempts: 1 })).id);
    await worker.run();

    expect(started).toEqual([]);
    for (const id of ids) {
      const task = (await client.get(id))!;
      expect(task.status).toBe("queued");
      expect(task.attempt).toBe(0);
      expect(task.worker_id).toBeNull();
    }
  });

  it("rejects a negative stop grace period", () => {
    expect(() => backend.worker({ stopGraceMs: -1 })).toThrow(/stopGraceMs/);
  });

  it("refuses to run again once stopped", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    worker.task("job", async () => ({}));
    await worker.background(async () => {});

    await expect(worker.run()).rejects.toThrow(/stopped/);
    await expect(worker.background(async () => {})).rejects.toThrow(/stopped/);
  });
});
