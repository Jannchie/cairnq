/**
 * A resource unit is held for as long as the handler holds the thing it stands
 * for — which, after `maxRunMs`, is longer than the call.
 *
 * At the ceiling the worker abandons the attempt: it records `handler_timeout`
 * and gives the concurrency slot back. Nothing stops the handler itself, so if
 * the unit came back with the slot, the next call on that resource would start
 * beside a handler still on the GPU, and "capacity 1 is mutual exclusion" would
 * hold only for handlers that never time out.
 *
 * The Python twin (tests/test_resource_held.py) asserts the same behaviors.
 */

import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { CairnQ, Worker } from "../src/index.js";
import { allTerminal, freshDbPath, sleep, waitFor } from "./helpers.js";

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

describe("a resource outlives an abandoned call", () => {
  it("keeps the unit until a handler abandoned at maxRunMs has really ended", async () => {
    const worker = Worker.sqlite(dbPath, {
      pollIntervalMs: 10,
      concurrency: 4,
      maxRunMs: 60,
      resources: { gpu: 1 },
    });
    let live = 0;
    let peak = 0;
    // Ignores ctx.signal, as a handler inside a native call would.
    worker.task("render", { resource: "gpu" }, async () => {
      live++;
      peak = Math.max(peak, live);
      await sleep(250);
      live--;
    });

    const ids: string[] = [];
    for (let i = 0; i < 3; i++) ids.push((await client.submit("render", {}, { maxAttempts: 1 })).id);
    await worker.background(async () => {
      await waitFor(() => allTerminal(client, ids), 5_000);
      await waitFor(() => live === 0, 5_000);
    });

    expect(peak, `gpu capacity is 1 but ${peak} handlers held it at once`).toBe(1);
    for (const id of ids) {
      const task = (await client.get(id))!;
      expect(task.status).toBe("failed");
      expect(task.error).toMatchObject({ code: "handler_timeout" });
    }
  });

  it("gives the concurrency slot back without waiting for that handler", async () => {
    const worker = Worker.sqlite(dbPath, {
      pollIntervalMs: 10,
      concurrency: 1,
      maxRunMs: 60,
      resources: { gpu: 1 },
    });
    let hung = false;
    let hungWhenQuickRan: boolean | null = null;
    worker.task("render", { resource: "gpu" }, async () => {
      hung = true;
      await sleep(600);
      hung = false;
    });
    worker.task("quick", async () => {
      hungWhenQuickRan = hung;
      return {};
    });

    const stuck = await client.submit("render", {}, { maxAttempts: 1 });
    await worker.background(async () => {
      await waitFor(() => hung, 5_000);
      const quick = await client.submit("quick", {});
      await waitFor(() => allTerminal(client, [stuck.id, quick.id]), 5_000);
    });

    // One slot, and the handler that had it was still going when `quick` ran.
    expect(hungWhenQuickRan).toBe(true);
  });

  it("refunds the unit at once when the handler ends with its call", async () => {
    const worker = Worker.sqlite(dbPath, {
      pollIntervalMs: 2_000,
      concurrency: 2,
      resources: { gpu: 1 },
    });
    worker.task("render", { resource: "gpu" }, async () => {
      await sleep(20);
      return {};
    });

    const ids: string[] = [];
    for (let i = 0; i < 4; i++) ids.push((await client.submit("render", {})).id);
    const started = Date.now();
    await worker.background(() => waitFor(() => allTerminal(client, ids), 5_000));

    // Far below one poll interval per task: each refund wakes the next claim.
    expect(Date.now() - started).toBeLessThan(1_500);
  });
});
