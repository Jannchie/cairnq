// Retention as a handle option rather than a chore.
//
// `purge` is the only thing that removes rows, and a queue whose payloads carry
// real data leaks disk until someone remembers to schedule it. These pin what the
// built-in sweep does — and, as much, what it refuses to do: purge on startup,
// hold the write lock for a whole backlog, or outlive the store it writes to.
import { describe, expect, it, vi } from "vitest";

import { CairnQ } from "../src/index.js";
import { RetentionSweeper } from "../src/retention.js";
import type { TaskStore } from "../src/store/base.js";
import { describeBackends } from "./backends.js";
import { failOne, finishOne, freshDbPath, sleep, waitFor } from "./helpers.js";

// Both dialects: purge is the statement whose optional filters `specialize`
// rewrites, and the two dialects reach an index by different routes — SQLite
// needs the rewrite because it plans before the parameters have values, Postgres
// re-plans and folds the branch itself. A sweep that quietly matched nothing on
// one of them would look exactly like a sweep with nothing to do.
describeBackends("retention", (backend) => {
  const client = (opts: Parameters<typeof backend.client>[0] = {}) => backend.client(opts);

  // The handle's own sweeper runs on the default hourly interval, so the
  // timer-driven cases drive a RetentionSweeper directly against the same store.
  // What the handle adds over that is wiring, and the startup case below is
  // where that wiring is observable.
  it("deletes terminal tasks past the cutoff, on its own", async () => {
    const c = await client();
    const done = await finishOne(c);
    const live = await c.submit("job", {});

    const sweeper = new RetentionSweeper(c.store, { olderThanMs: 0, intervalMs: 20 });
    sweeper.start();
    try {
      await waitFor(async () => (await c.get(done)) === null);
      expect(await c.get(done)).toBeNull();
      // Only terminal rows go: the queued task is still there to be claimed.
      expect((await c.get(live.id))?.status).toBe("queued");
    } finally {
      await sweeper.stop();
    }
  });

  // Builds its own handle rather than taking one from the fixture: the fixture
  // connects, and connecting is the thing under test. SQLite-only for the same
  // reason — lazy connect is a TaskStore property, not a dialect one, and a
  // Postgres arm would only re-prove it against a slower backend.
  it.runIf(backend.name === "sqlite")("starts without an explicit connect", async () => {
    // connect() is optional — every operation connects lazily — so retention
    // that only ran for callers who remembered to call it would be a silent leak
    // in the feature that exists to prevent one.
    const c = CairnQ.sqlite(freshDbPath());
    const sweeper = new RetentionSweeper(c.store, { olderThanMs: 0, intervalMs: 20 });
    sweeper.start(); // sweeping a store nothing has connected yet
    try {
      const done = await finishOne(c);
      await waitFor(async () => (await c.get(done)) === null);
      expect(await c.get(done)).toBeNull();
    } finally {
      await sweeper.stop();
      await c.close();
    }
  });

  it("keeps tasks that have not aged out", async () => {
    const c = await client();
    const done = await finishOne(c);
    const sweeper = new RetentionSweeper(c.store, { olderThanMs: 3_600_000, intervalMs: 20 });
    sweeper.start();
    try {
      await sleep(80);
      expect(await c.get(done)).not.toBeNull();
    } finally {
      await sweeper.stop();
    }
  });

  it("does not purge on startup", async () => {
    // A process that restarts often would otherwise issue a write burst on every
    // boot — exactly when the store is busiest. Through the handle, since this is
    // the one thing the handle's own sweeper does at construction time.
    const c = await client({ retention: 0 });
    const done = await finishOne(c);
    await sleep(50);
    expect(await c.get(done)).not.toBeNull();
  });

  // ...but soon after. A whole interval before the first sweep — an hour, by
  // default — meant a process that never lived that long never swept at all.
  it("sweeps soon after start, not a whole interval later", async () => {
    const c = await client();
    const done = await finishOne(c);
    const sweeper = new RetentionSweeper(c.store, {
      olderThanMs: 0,
      intervalMs: 3_600_000,
      firstSweepDelayMs: 20,
    });
    sweeper.start();
    try {
      await waitFor(async () => (await c.get(done)) === null);
      expect(await c.get(done)).toBeNull();
    } finally {
      await sweeper.stop();
    }
  });

  it("applies the retention rules on demand through the handle", async () => {
    const c = await client({ retention: 0 });
    const done = await finishOne(c);
    const live = await c.submit("job", {});
    // A cutoff of 0 means "finished before now", so step past the millisecond
    // the task finished in. The handle's own sweeper is still half a minute
    // from its first sweep, so what deletes the row is this call.
    await sleep(5);
    expect(await c.sweep()).toBe(1);
    expect(await c.get(done)).toBeNull();
    expect((await c.get(live.id))?.status).toBe("queued");

    // Without rules there is nothing to apply, and saying so beats returning 0.
    const plain = await client();
    await expect(plain.sweep()).rejects.toThrow(/retention/);
  });

  it("stops without leaving a purge behind it", async () => {
    const c = await client();
    const done = await finishOne(c);
    const sweeper = new RetentionSweeper(c.store, { olderThanMs: 0, intervalMs: 10 });
    sweeper.start();
    await waitFor(async () => (await c.get(done)) === null);
    // stop() awaited the sweep in flight, so nothing after this can be mid-write
    // against a store that is already gone.
    await sweeper.stop();
    await c.close();

    const reopened = await client();
    expect(await reopened.get(done)).toBeNull();
  });

  it("keeps sweeping after a sweep that threw", async () => {
    const c = await client();
    const store = c.store;
    const realPurge = store.purge.bind(store);
    let failures = 2;
    store.purge = async (input) => {
      if (failures-- > 0) throw new Error("database is locked");
      return realPurge(input);
    };
    const done = await finishOne(c);

    const sweeper = new RetentionSweeper(store, { olderThanMs: 0, intervalMs: 20 });
    sweeper.start();
    try {
      // A purge that failed because the database was busy is not a reason to
      // stop retaining, so the schedule survives it.
      await waitFor(async () => (await c.get(done)) === null);
      expect(await c.get(done)).toBeNull();
      expect(failures).toBeLessThan(0);
    } finally {
      await sweeper.stop();
      store.purge = realPurge;
    }
  });

  it("refuses a cutoff or interval that cannot mean anything", async () => {
    await expect(client({ retention: -1 })).rejects.toThrow(/olderThanMs/);
    const c = await client();
    expect(() => new RetentionSweeper(c.store, { olderThanMs: 0, intervalMs: 0 })).toThrow(/intervalMs/);
  });

  it("keeps each status on its own clock", async () => {
    // Retention needs are tiered: succeeded rows are spent once consumed, failed
    // ones are worth keeping for diagnosis. A status the map does not name is
    // never swept — granularity is an explicit statement of what may go.
    const c = await client({ retention: { olderThanMs: { succeeded: 0 }, intervalMs: 20 } });
    const done = await finishOne(c);
    const failed = await failOne(c);

    await waitFor(async () => (await c.get(done)) === null);
    expect(await c.get(done)).toBeNull();
    expect((await c.get(failed))?.status).toBe("failed");
  });

  it("refuses a per-status map that names nothing, or a live status", async () => {
    await expect(client({ retention: { olderThanMs: {} } })).rejects.toThrow(/at least one rule/);
    await expect(client({ retention: { olderThanMs: { queued: 0 } as never } })).rejects.toThrow(/terminal/);
    await expect(client({ retention: { olderThanMs: { succeeded: -1 } } })).rejects.toThrow(/>= 0/);
  });

  it("refuses a rule array that names nothing, or a rule purge would reject", async () => {
    await expect(client({ retention: { olderThanMs: [] } })).rejects.toThrow(/at least one rule/);
    await expect(
      client({ retention: { olderThanMs: [{ status: "queued" as never, olderThanMs: 0 }] } }),
    ).rejects.toThrow(/terminal/);
    await expect(client({ retention: { olderThanMs: [{ olderThanMs: -1 }] } })).rejects.toThrow(
      />= 0/,
    );
  });

  it("sweeps each rule on its own cutoff, so one queue's retention is not the other's", async () => {
    const c = await client();
    const rpc = await finishOne(c, { queue: "rpc" });
    const job = await finishOne(c, { queue: "jobs" });
    const broken = await failOne(c, { queue: "jobs" });
    await sleep(10); // purge deletes strictly-older rows

    const sweeper = new RetentionSweeper(c.store, {
      // The shape the whole feature is for: one installation, two workloads —
      // an RPC result spent on read, a job's failure kept for diagnosis.
      olderThanMs: [
        { queue: "rpc", olderThanMs: 0 },
        { queue: "jobs", status: "failed", olderThanMs: 3_600_000 },
      ],
      intervalMs: 3_600_000,
    });
    expect(await sweeper.sweep()).toBe(1);
    expect(await c.get(rpc)).toBeNull();
    // Neither jobs row matched: the succeeded one has no rule at all, and the
    // failed one has an hour to go.
    expect((await c.get(job))?.status).toBe("succeeded");
    expect((await c.get(broken))?.status).toBe("failed");
  });

  it("reports a failed sweep through onError", async () => {
    const c = await client();
    const store = c.store;
    const realPurge = store.purge.bind(store);
    store.purge = async () => {
      throw new Error("database is locked");
    };
    const errors: unknown[] = [];
    const sweeper = new RetentionSweeper(store, {
      olderThanMs: 0,
      intervalMs: 20,
      onError: (e) => errors.push(e),
    });
    sweeper.start();
    try {
      await waitFor(async () => errors.length > 0);
      expect(String(errors[0])).toMatch(/locked/);
    } finally {
      await sweeper.stop();
      store.purge = realPurge;
    }
  });
});

/** The sweeper's fixed rows-per-statement limit. */
const FULL_BATCH = 1_000;

/**
 * A store whose `purge` hands back a scripted sequence of batch sizes, then
 * nothing.
 *
 * The drain loop keeps going while a batch comes back full, and "full" is now a
 * fixed 1000 — so a real backlog spanning more than one statement would be 1001
 * seeded rows per test. The loop reads nothing but how many ids came back, so
 * scripting the batches exercises the same code in milliseconds.
 */
function scriptedStore(...sizes: number[]): TaskStore {
  let call = 0;
  return {
    purge: async () => {
      const n = sizes[call] ?? 0;
      call++;
      return Array.from({ length: n }, (_, i) => `t${call}-${i}`);
    },
  } as unknown as TaskStore;
}

// Dialect-free: every one of these is about the drain loop's own bookkeeping,
// which never reaches SQL.
describe("retention drains", () => {
  it("waits about half a minute for the first sweep, and never longer than the interval", async () => {
    const firstNap = async (opts: { intervalMs?: number; firstSweepDelayMs?: number }) => {
      const timers = vi.spyOn(globalThis, "setTimeout");
      const sweeper = new RetentionSweeper(scriptedStore(), { olderThanMs: 0, ...opts });
      try {
        sweeper.start(); // the loop reaches its first sleep before start() returns
        return timers.mock.calls.at(-1)?.[1] as number;
      } finally {
        timers.mockRestore();
        await sweeper.stop();
      }
    };
    const drawn: number[] = [];
    for (let i = 0; i < 20; i++) {
      const nap = await firstNap({});
      expect(nap).toBeGreaterThanOrEqual(15_000);
      expect(nap).toBeLessThanOrEqual(45_000);
      drawn.push(nap);
    }
    // Jittered: replicas booted together must not all sweep in one second.
    expect(new Set(drawn).size).toBeGreaterThan(1);
    expect(await firstNap({ intervalMs: 20 })).toBe(20);
    expect(await firstNap({ firstSweepDelayMs: 0 })).toBe(0);
    expect(() => new RetentionSweeper(scriptedStore(), { olderThanMs: 0, firstSweepDelayMs: -1 })).toThrow(
      /firstSweepDelayMs/,
    );
  });

  it("drains a backlog larger than one statement", async () => {
    const sweeper = new RetentionSweeper(scriptedStore(FULL_BATCH, FULL_BATCH, 7), { olderThanMs: 0 });
    expect(await sweeper.sweep()).toBe(2 * FULL_BATCH + 7);
  });

  it("stops promptly after an on-demand sweep, not an interval later", async () => {
    // sweep() is public and documented as the way to drain on demand, and its
    // between-batches yield is a sleep of its own. When those sleeps shared one
    // slot with the scheduled loop's, the manual one overwrote and then cleared
    // it — stop() had nothing left to wake and close() blocked for the whole
    // interval. An hour, at the default.
    const sweeper = new RetentionSweeper(scriptedStore(FULL_BATCH), {
      olderThanMs: 0,
      intervalMs: 3_600_000,
    });
    sweeper.start();
    await sweeper.sweep();

    const startedAt = Date.now();
    await sweeper.stop();
    expect(Date.now() - startedAt).toBeLessThan(1_000);
  });

  it("waits for an on-demand sweep when stopped, and cuts it short", async () => {
    // close() stops the sweeper and then closes the store, on the promise
    // that no purge outlives it. stop() used to wait for the scheduled loop
    // only, so a sweep() somebody had called directly went on purging — into
    // a store that was closing, or already closed.
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let calls = 0;
    const slow = {
      purge: async () => {
        calls++;
        await gate;
        // A full batch: there is more to delete, were it to go on.
        return Array.from({ length: FULL_BATCH }, (_, i) => `t${calls}-${i}`);
      },
    } as unknown as TaskStore;
    const sweeper = new RetentionSweeper(slow, { olderThanMs: 0, intervalMs: 3_600_000 });

    const sweep = sweeper.sweep(); // now inside its first purge
    let stopped = false;
    const stop = sweeper.stop().then(() => (stopped = true));
    await new Promise((r) => setTimeout(r, 20));
    expect(stopped, "stop() returned with a purge still in flight").toBe(false);

    release();
    await stop;
    expect(await sweep).toBe(FULL_BATCH);
    expect(calls).toBe(1);
  });

  it("purges nothing for a sweep called while it is stopping", async () => {
    // stop() waits for the sweeps in flight when it looks. One called while
    // it is still waiting is not among them, and would go on purging into
    // the store its caller is about to close — so it does not start.
    const gates: Array<() => void> = [];
    let calls = 0;
    const slow = {
      purge: async () => {
        calls++;
        await new Promise<void>((r) => gates.push(r));
        return [];
      },
    } as unknown as TaskStore;
    const sweeper = new RetentionSweeper(slow, { olderThanMs: 0, intervalMs: 3_600_000 });

    const first = sweeper.sweep();
    const stop = sweeper.stop();
    await new Promise((r) => setTimeout(r, 10)); // stop() is now waiting on `first`
    expect(await sweeper.sweep()).toBe(0);
    expect(calls).toBe(1);

    gates[0]();
    await stop;
    await first;
    expect(calls).toBe(1);
  });

  it("stops under a caller that sweeps until nothing is left", async () => {
    // `while ((await sweep()) > 0)` over a backlog that never runs dry. Each
    // sweep cut short by the stop reports what it deleted, the caller asks
    // again, and a stop that waited for whatever was in flight never ended
    // while the caller went on. The caller is what shows it: it gave up only
    // at its own cap of rounds.
    const store = {
      purge: async (input: { limit: number }) => Array.from({ length: input.limit }, (_, i) => `t${i}`),
    } as unknown as TaskStore;
    const sweeper = new RetentionSweeper(store, { olderThanMs: 0, intervalMs: 3_600_000, limit: 5 });

    let rounds = 0;
    const caller = (async () => {
      while ((await sweeper.sweep()) > 0 && rounds < 10_000) rounds++;
    })();
    await new Promise((r) => setTimeout(r, 10));
    let stopped = false;
    const stop = sweeper.stop().then(() => (stopped = true));
    await new Promise((r) => setTimeout(r, 200));
    expect(stopped).toBe(true);
    await stop;
    await caller;
    expect(rounds, "the caller's sweeps went on purging through the stop").toBeLessThan(10_000);
  });

  it("ends a drain that is stopped between two batches without another purge", async () => {
    // The stop lands while the drain has handed the loop back. It must not
    // come back for one more statement first.
    let calls = 0;
    const store = {
      purge: async () => {
        calls++;
        // Fires during the yield that follows this batch: queued before the
        // yield's own timer, after the check that precedes it.
        if (calls === 1) setTimeout(() => void sweeper.stop(), 0);
        return Array.from({ length: FULL_BATCH }, (_, i) => `t${calls}-${i}`);
      },
    } as unknown as TaskStore;
    const sweeper = new RetentionSweeper(store, { olderThanMs: 0, intervalMs: 3_600_000 });

    expect(await sweeper.sweep()).toBe(FULL_BATCH);
    expect(calls).toBe(1);
  });

  it("still drains on demand after it has been stopped", async () => {
    // sweep() is documented as a direct call — "after a backfill, or from a
    // maintenance command" — and stop() used to leave it crippled. `stopping` is
    // how a sweep in flight cuts itself short, and only start() ever cleared it,
    // so a later sweep() returned after its FIRST batch, reporting success and
    // leaving the rest behind with no indication anything had been skipped.
    const sweeper = new RetentionSweeper(scriptedStore(FULL_BATCH, 5), { olderThanMs: 0, intervalMs: 20 });
    sweeper.start();
    await sweeper.stop();

    expect(await sweeper.sweep()).toBe(FULL_BATCH + 5);
  });

  it("holds the process open for the length of an on-demand drain", async () => {
    // The between-batches yield used to be unref'd, like the scheduled loop's
    // interval. For the loop that is right — retention is housekeeping and must
    // never be why a process refuses to exit — but sweep() is a call somebody is
    // AWAITING, and an unref'd timer let Node decide the loop was idle and exit
    // mid-drain, leaving the promise unsettled: a maintenance command that swept
    // two rows of seven and exited 13. Asserted through the timer's own flag,
    // since a test runner keeps the loop alive and would hide the difference.
    const sweeper = new RetentionSweeper(scriptedStore(FULL_BATCH, 2), { olderThanMs: 0 });

    // Only the drain's own 0ms yields are watched, and only whether each of
    // those was unref'd — other timers in flight say nothing about this.
    const yields: { unrefd: boolean }[] = [];
    const realSetTimeout = globalThis.setTimeout;
    globalThis.setTimeout = ((fn: () => void, ms?: number) => {
      const timer = realSetTimeout(fn, ms);
      if (ms === 0) {
        const seen = { unrefd: false };
        yields.push(seen);
        const unref = timer.unref.bind(timer);
        timer.unref = () => {
          seen.unrefd = true;
          return unref();
        };
      }
      return timer;
    }) as typeof setTimeout;
    try {
      expect(await sweeper.sweep()).toBe(FULL_BATCH + 2);
    } finally {
      globalThis.setTimeout = realSetTimeout;
    }
    expect(yields.length).toBeGreaterThan(0);
    expect(yields.some((y) => y.unrefd)).toBe(false);
  });

  it("hands the loop back between batches of a drain after a stop", async () => {
    // The subtler half of the same bug: stop() resolved the shared stop signal,
    // and sweep()'s between-batches yield races that signal. Left spent, the
    // yield resolved on a microtask instead of on a timer, so a long drain never
    // handed the event loop back — starving exactly the submits and claims it is
    // there to protect. Asserted by racing the drain against a macrotask: a real
    // yield lets the timer fire somewhere in the middle.
    const sweeper = new RetentionSweeper(scriptedStore(FULL_BATCH, 2), { olderThanMs: 0, intervalMs: 20 });
    sweeper.start();
    await sweeper.stop();

    let ticked = false;
    setTimeout(() => (ticked = true), 0);
    await sweeper.sweep();
    expect(ticked).toBe(true);
  });
});

// Both dialects, for the same reason as the sweeper above — and more directly:
// these ARE the optional filters `specialize` rewrites, one per test.
describeBackends("purge filters", (backend) => {
  const client = (opts: Parameters<typeof backend.client>[0] = {}) => backend.client(opts);

  it("deletes only rows matching a status filter", async () => {
    const c = await client();
    const done = await finishOne(c);
    const failed = await failOne(c);
    await sleep(10); // purge deletes strictly-older rows; same-ms completion would miss

    expect(await c.purge({ status: "succeeded" })).toEqual([done]);
    expect((await c.get(failed))?.status).toBe("failed");
  });

  it("deletes only rows matching a queue filter", async () => {
    const c = await client();
    const rpc = await finishOne(c, { queue: "rpc" });
    const job = await finishOne(c, { queue: "jobs" });
    await sleep(10); // purge deletes strictly-older rows; same-ms completion would miss

    expect(await c.purge({ queue: "rpc" })).toEqual([rpc]);
    expect((await c.get(job))?.status).toBe("succeeded");
  });

  it("deletes only rows matching a name filter", async () => {
    const c = await client();
    const alpha = await finishOne(c, { name: "alpha" });
    const beta = await finishOne(c, { name: "beta" });
    await sleep(10); // purge deletes strictly-older rows; same-ms completion would miss

    expect(await c.purge({ name: "alpha" })).toEqual([alpha]);
    expect((await c.get(beta))?.status).toBe("succeeded");
  });

  it("refuses a status filter that could never match", async () => {
    const c = await client();
    await expect(c.purge({ status: "queued" })).rejects.toThrow(/terminal/);
  });

});
