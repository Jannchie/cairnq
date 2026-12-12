// Backpressure: the depth probe's semantics and the gate built on it.
//
// Without these a producer that outruns its workers is bounded only by disk.
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { AlreadyExists, CairnQ, QueueFull, Worker } from "../src/index.js";
import { QueueDepthGate } from "../src/backpressure.js";
import { SQLiteStore } from "../src/store/sqlite.js";
import { freshDbPath, sleep, succeedNext, waitFor } from "./helpers.js";

let dbPath: string;
let client: CairnQ;

beforeEach(async () => {
  dbPath = freshDbPath();
  client = CairnQ.sqlite(dbPath);
  await client.connect();
});

afterEach(async () => {
  await client.close();
});

// The statement's own semantics — headroom, saturation at 0, queued-only,
// per-queue isolation, delayed tasks counting — live in the conformance scenario
// (cairnq-protocol/conformance/scenarios/queue_depth.json), which runs in both
// SDKs against both dialects. Repeating them here would be strictly weaker
// coverage in a second place to maintain. What stays is SDK-side validation,
// which the SQL never sees.
describe("queueDepth", () => {
  it("rejects a negative limit rather than reading it as unbounded", async () => {
    await expect(client.queueDepth("default", -1)).rejects.toThrow(/non-negative/);
  });
});

describe("QueueDepthGate", () => {
  it("lets submits through while the queue is under its limit", async () => {
    const gated = CairnQ.sqlite(dbPath, { maxQueueDepth: 3 });
    await gated.connect();
    try {
      for (let i = 0; i < 3; i++) await gated.submit("job", { i });
      expect(await client.queueDepth("default", 10)).toBe(7);
    } finally {
      await gated.close();
    }
  });

  it("blocks at the limit and proceeds once a worker drains the queue", async () => {
    const gated = CairnQ.sqlite(dbPath, { maxQueueDepth: 2 });
    await gated.connect();
    const worker = new Worker(new SQLiteStore(dbPath), ["default"], { pollIntervalMs: 20 });
    try {
      await gated.submit("job", { i: 0 });
      await gated.submit("job", { i: 1 });

      let released = false;
      const blocked = gated.submit("job", { i: 2 });
      void blocked.then(() => (released = true));
      await sleep(150);
      expect(released).toBe(false); // still waiting on a full queue

      worker.task("job", async () => ({ ok: true }));
      const runner = worker.run();
      // Not that it resolved — awaiting it already says that — but that the task
      // the gate held back actually reached the queue once room appeared.
      const task = await blocked;
      expect(task.queue).toBe("default");
      expect(await client.get(task.id)).not.toBeNull();

      worker.stop();
      await runner;
    } finally {
      await worker.close();
      await gated.close();
    }
  });

  it("raises QueueFull on timeout and enqueues nothing", async () => {
    const gated = CairnQ.sqlite(dbPath, {
      maxQueueDepth: 1,
      maxQueueWaitMs: 120,
    });
    await gated.connect();
    try {
      await gated.submit("job", { i: 0 });
      await expect(gated.submit("job", { i: 1 })).rejects.toThrow(QueueFull);
      // The whole point of raising: the backlog did not grow past the limit.
      expect(await client.queueDepth("default", 10)).toBe(9);
    } finally {
      await gated.close();
    }
  });

  // A keyed submit that adds no row adds no depth, so a full queue has nothing
  // to push back on: it used to wait out maxQueueWaitMs and raise QueueFull
  // about a task that already existed.
  it("returns the task already under a key without waiting on a full queue", async () => {
    const gated = CairnQ.sqlite(dbPath, { maxQueueDepth: 1, maxQueueWaitMs: 120 });
    await gated.connect();
    try {
      const first = await gated.submit("job", { i: 0 }, { key: "k" });
      const again = await gated.submit("job", { i: 1 }, { key: "k" });
      expect(again.id).toBe(first.id);
      const cached = await gated.submit("job", { i: 2 }, { key: "k", conflict: "reuse-succeeded" });
      expect(cached.id).toBe(first.id);
    } finally {
      await gated.close();
    }
  });

  it("raises AlreadyExists, not QueueFull, for a rejected key on a full queue", async () => {
    const gated = CairnQ.sqlite(dbPath, { maxQueueDepth: 1, maxQueueWaitMs: 120 });
    await gated.connect();
    try {
      await gated.submit("job", { i: 0 }, { key: "k" });
      await expect(gated.submit("job", { i: 1 }, { key: "k", conflict: "reject" })).rejects.toThrow(
        AlreadyExists,
      );
    } finally {
      await gated.close();
    }
  });

  it("still gates a keyed submit that inserts a row", async () => {
    const gated = CairnQ.sqlite(dbPath, { maxQueueDepth: 1, maxQueueWaitMs: 120 });
    await gated.connect();
    try {
      const first = await gated.submit("job", { i: 0 }, { key: "k" });
      // A new key and a replacement both add a row.
      await expect(gated.submit("job", { i: 1 }, { key: "other" })).rejects.toThrow(QueueFull);
      await expect(
        gated.submit("job", { i: 2 }, { key: "k", conflict: "replace" }),
      ).rejects.toThrow(QueueFull);
      expect((await client.getByKey("k"))?.id).toBe(first.id);
      expect(await client.queueDepth("default", 10)).toBe(9);
    } finally {
      await gated.close();
    }
  });

  it("gates a key whose running task has a cancel request pending", async () => {
    // Such a task is not handed back — it is already lost — so the submit
    // inserts, and an insert waits. Read from the status alone it looked like
    // work in flight, and the new row went past a full queue unchecked.
    const gated = CairnQ.sqlite(dbPath, { maxQueueDepth: 1, maxQueueWaitMs: 120 });
    await gated.connect();
    try {
      const doomed = await gated.submit("job", {}, { key: "k" });
      await client.store.claim({ queues: ["default"], workerId: "w1", leaseMs: 5_000 });
      await client.cancel(doomed.id);
      await gated.submit("job", {}); // the queue is full again

      await expect(gated.submit("job", {}, { key: "k" })).rejects.toThrow(QueueFull);
      await expect(
        gated.submit("job", {}, { key: "k", conflict: "reuse-succeeded" }),
      ).rejects.toThrow(QueueFull);
      expect((await client.getByKey("k"))?.id).toBe(doomed.id);
    } finally {
      await gated.close();
    }
  });

  it("gates a key whose task is finished, unless its result is reused", async () => {
    // What skips the gate is the submit adding no row, not the key existing.
    // Under a finished task `reuse` inserts, and so does `reuse-succeeded`
    // when the task failed — both wait like any other insert. Only a
    // succeeded task read as a cached result comes back from a full queue at
    // once.
    const gated = CairnQ.sqlite(dbPath, { maxQueueDepth: 1, maxQueueWaitMs: 120 });
    await gated.connect();
    try {
      const done = await gated.submit("job", {}, { key: "done" });
      await succeedNext(client);
      const failed = await gated.submit("job", {}, { key: "failed" });
      await client.store.claim({ queues: ["default"], workerId: "w1", leaseMs: 5_000 });
      await client.store.fail({
        taskId: failed.id,
        workerId: "w1",
        error: { code: "boom" },
        retryable: false,
      });
      await gated.submit("job", {}); // the queue is full again

      await expect(gated.submit("job", {}, { key: "done" })).rejects.toThrow(QueueFull);
      await expect(
        gated.submit("job", {}, { key: "failed", conflict: "reuse-succeeded" }),
      ).rejects.toThrow(QueueFull);
      const cached = await gated.submit(
        "job",
        {},
        { key: "done", conflict: "reuse-succeeded" },
      );
      expect(cached.id).toBe(done.id);
      expect(cached.status).toBe("succeeded");
    } finally {
      await gated.close();
    }
  });

  it("gates only the queues a per-queue limit names", async () => {
    const gated = CairnQ.sqlite(dbPath, {
      maxQueueDepth: { tight: 1 },
      maxQueueWaitMs: 60,
    });
    await gated.connect();
    try {
      await gated.submit("job", {}, { queue: "tight" });
      await expect(gated.submit("job", {}, { queue: "tight" })).rejects.toThrow(QueueFull);
      // "loose" is not listed, so it is not gated at all.
      for (let i = 0; i < 5; i++) await gated.submit("job", { i }, { queue: "loose" });
      expect(await client.queueDepth("loose", 10)).toBe(5);
    } finally {
      await gated.close();
    }
  });

  it("amortizes the probe across a grant instead of reading per submit", async () => {
    const store = new SQLiteStore(dbPath);
    await store.connect();
    let probes = 0;
    const realDepth = store.queueDepth.bind(store);
    store.queueDepth = async (queue, maxDepth) => {
      probes++;
      return realDepth(queue, maxDepth);
    };
    const gated = new CairnQ(store, { maxQueueDepth: 1_000 });
    try {
      for (let i = 0; i < 20; i++) await gated.submit("job", { i });
      // One probe's grant covers the run; the check is not a read per submit.
      expect(probes).toBe(1);
    } finally {
      await gated.close();
    }
  });

  it("shares one in-flight probe across concurrent submits", async () => {
    const store = new SQLiteStore(dbPath);
    await store.connect();
    let probes = 0;
    const realDepth = store.queueDepth.bind(store);
    store.queueDepth = async (queue, maxDepth) => {
      probes++;
      await sleep(20); // hold it open so the others must join rather than start their own
      return realDepth(queue, maxDepth);
    };
    const gated = new CairnQ(store, { maxQueueDepth: 1_000 });
    try {
      await Promise.all(Array.from({ length: 8 }, (_, i) => gated.submit("job", { i })));
      expect(probes).toBe(1);
      expect(await client.queueDepth("default", 100)).toBe(92);
    } finally {
      await gated.close();
    }
  });

  it("gates TaskContext.submit too — a handler spawning children is a producer", async () => {
    // "blocker" has no handler on this worker, so it is never claimed and holds
    // the queue at its limit for the whole test — no timing luck involved.
    await client.submit("parent", {});
    await client.submit("blocker", {});

    const worker = new Worker(new SQLiteStore(dbPath), ["default"], {
      concurrency: 1,
      pollIntervalMs: 10,
      maxQueueDepth: 1,
      maxQueueWaitMs: 100,
    });
    let caught: unknown;
    worker.task("parent", async (ctx) => {
      try {
        await ctx.submit("child", {});
      } catch (err) {
        caught = err;
      }
      return {};
    });
    const runner = worker.run();
    try {
      await waitFor(() => caught !== undefined, 3_000);
      expect(caught).toBeInstanceOf(QueueFull);
      // Gating the client alone would have let this through: a worker process
      // has no CairnQ handle, so the fan-out path would be the one unbounded one.
      expect(await client.list({ name: "child" })).toHaveLength(0);
    } finally {
      worker.stop();
      await runner;
      await worker.close();
    }
  });

  it("refuses a limit below 1 at construction, not at the first blocked submit", () => {
    const store = new SQLiteStore(dbPath);
    expect(() => new QueueDepthGate(store, { maxQueueDepth: 0 })).toThrow(/>= 1/);
    expect(() => new QueueDepthGate(store, { maxQueueDepth: { q: -1 } })).toThrow(/>= 1/);
  });
});
