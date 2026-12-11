/**
 * Priority across names that draw separately.
 *
 * A name that sets `batch` or joins a `resource` claims in a draw of its own,
 * and `priority` used to order rows only inside one draw — so giving a name a
 * resource quietly stopped its priority from meaning anything against the other
 * names on that resource. The worker now asks each name for the priority of its
 * first due task before drawing, and serves the highest first.
 *
 * Both dialects: the read behind it (`claim_heads`) is a statement per dialect
 * and shares nothing between them but its intent.
 *
 * The Python twin (tests/test_priority_across_names.py) asserts the same
 * behaviors.
 */

import { beforeEach, expect, it } from "vitest";

import type { CairnQ, Worker } from "../src/index.js";
import { describeBackends } from "./backends.js";
import { allTerminal, sleep, waitFor } from "./helpers.js";

let client: CairnQ;

async function drain(ids: string[], worker: Worker) {
  await worker.background(async () => {
    await waitFor(() => allTerminal(client, ids), 10_000);
  });
}

async function submitMany(name: string, n: number, opts: Record<string, unknown> = {}) {
  const ids: string[] = [];
  for (let i = 0; i < n; i++) ids.push((await client.submit(name, {}, opts)).id);
  return ids;
}

/** Register `names` on one GPU, each recording when it ran. */
function onGpu(worker: Worker, order: string[], names: string[]) {
  for (const name of names) {
    worker.task(name, { resource: "gpu" }, async () => {
      order.push(name);
      await sleep(10);
    });
  }
}

const repeat = (name: string, n: number) => Array<string>(n).fill(name);

describeBackends("priority across names", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("draws the higher-priority name first on a shared resource", async () => {
    // The case behind it: queries and ingestion on one GPU. Taking turns would
    // put a query behind an ingest call every other time.
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 2, resources: { gpu: 1 } });
    const order: string[] = [];
    onGpu(worker, order, ["ingest", "query"]);

    const ids = [
      ...(await submitMany("ingest", 5)),
      ...(await submitMany("query", 3, { priority: 10 })),
    ];
    await drain(ids, worker);

    expect(order).toEqual([...repeat("query", 3), ...repeat("ingest", 5)]);
  });

  it("still takes turns between names at one priority", async () => {
    // Priority decides first; among equals it is still the name that has waited
    // longest, so a deep backlog on one name cannot starve another.
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 2, resources: { gpu: 1 } });
    const order: string[] = [];
    onGpu(worker, order, ["ingest", "query"]);

    const ids = [
      ...(await submitMany("ingest", 4, { priority: 3 })),
      ...(await submitMany("query", 4, { priority: 3 })),
    ];
    await drain(ids, worker);

    expect(order).toEqual(Array.from({ length: 8 }, (_, i) => (i % 2 ? "query" : "ingest")));
  });

  it("takes turns call by call when several start in one poll", async () => {
    // Three units, so a poll starts three calls: A, B, A. The turn then has to
    // pass to B — whoever was served last waits longest — and the next poll go
    // B, A, B. Ordered by who was served first instead, every poll began with
    // A again and A took two starts in three for as long as both had work.
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 3, resources: { gpu: 3 } });
    const order: string[] = [];
    onGpu(worker, order, ["ingest", "query"]);

    const ids = [
      ...(await submitMany("ingest", 6, { priority: 3 })),
      ...(await submitMany("query", 6, { priority: 3 })),
    ];
    await drain(ids, worker);

    // However the twelve fall into polls, the starts alternate.
    expect(order).toEqual(Array.from({ length: 12 }, (_, i) => (i % 2 ? "query" : "ingest")));
  });

  it("decides between names that share only the worker's budget", async () => {
    // No resource involved: two batched names and one call slot. The slot is
    // what they compete for, and priority decides that too.
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 1 });
    const order: string[] = [];
    for (const name of ["embed", "report"]) {
      worker.task(name, { batch: 2 }, async () => {
        order.push(name);
        await sleep(10);
      });
    }

    const ids = [
      ...(await submitMany("embed", 4)),
      ...(await submitMany("report", 2, { priority: 5 })),
    ];
    await drain(ids, worker);

    expect(order).toEqual(["report", "embed", "embed"]);
  });

  it("does not let a name carry its backlog past another name's priority", async () => {
    // Two units free at once. The name with the highest head must not take
    // both: what stands behind its head is a backlog at 0, and the other
    // name has work at 5.
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 4, resources: { gpu: 2 } });
    const order: number[] = [];
    for (const name of ["query", "ingest"]) {
      worker.task(name, { resource: "gpu" }, async (_ctx, payload) => {
        order.push(payload.priority as number);
        await sleep(50);
      });
    }

    const ids: string[] = [];
    for (const [name, priority] of [
      ["query", 10],
      ["query", 0],
      ["query", 0],
      ["ingest", 5],
      ["ingest", 5],
    ] as const) {
      ids.push((await client.submit(name, { priority }, { priority })).id);
    }
    await drain(ids, worker);

    expect(order).toEqual([10, 5, 5, 0, 0]);
  });

  it("orders calls by priority, a batch filling from its own name", async () => {
    // With batches, what priority orders is the calls: the next call goes
    // to the name whose first due task ranks highest. A batch is filled from
    // its own name, so the task at 10 brings one at 0 along — and no more
    // than that one call's worth.
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 2 });
    const order: string[] = [];
    for (const name of ["embed", "report"]) {
      worker.task(name, { batch: 2 }, async () => {
        order.push(name);
        await sleep(50);
      });
    }

    const ids = [
      ...(await submitMany("embed", 1, { priority: 10 })),
      ...(await submitMany("embed", 3)),
      ...(await submitMany("report", 4, { priority: 5 })),
    ];
    await drain(ids, worker);

    expect(order).toEqual(["embed", "report", "report", "embed"]);
  });

  it("does not let a task that is not due lend its priority", async () => {
    // The head is the first row a draw would *take*. A delayed task outranks
    // nothing until it is due, however high its priority.
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 2, resources: { gpu: 1 } });
    const order: string[] = [];
    onGpu(worker, order, ["ingest", "query"]);

    const later = await client.submit("query", {}, { priority: 10, delayMs: 60_000 });
    await client.submit("query", {});
    const ids = await submitMany("ingest", 3, { priority: 1 });
    await worker.background(async () => {
      await waitFor(() => allTerminal(client, ids), 10_000);
      await waitFor(() => order.length === 4, 5_000);
    });

    expect(order).toEqual([...repeat("ingest", 3), "query"]);
    expect((await client.get(later.id))!.status).toBe("queued");
  });

  it("reads the head across every queue the worker watches", async () => {
    const worker = backend.worker({
      queues: ["bulk", "live"],
      pollIntervalMs: 20,
      concurrency: 2,
      resources: { gpu: 1 },
    });
    const order: string[] = [];
    onGpu(worker, order, ["ingest", "query"]);

    const ids = [
      ...(await submitMany("ingest", 3, { queue: "bulk" })),
      ...(await submitMany("query", 2, { queue: "live", priority: 10 })),
    ];
    await drain(ids, worker);

    expect(order).toEqual([...repeat("query", 2), ...repeat("ingest", 3)]);
  });
});
