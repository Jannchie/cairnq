/**
 * The runtime half of the typed task surface.
 *
 * `Task<P, R>` makes claims about rows: a result exists on a succeeded task and
 * nowhere else, a failed task always carries an error envelope of five known
 * fields, and an error can outlive the attempt that wrote it. The compiler takes
 * those on trust (test/types/typed-tasks.ts pins the types themselves); this
 * file checks them against what the store actually returns, on both dialects.
 *
 * The Python twin (tests/test_typed_tasks.py) asserts the same behaviors.
 */

import { beforeEach, expect, it } from "vitest";

import { AlreadyExists, type CairnQ, defineTask, TaskError } from "../src/index.js";
import { describeBackends } from "./backends.js";

let client: CairnQ;

const ENVELOPE_FIELDS = ["code", "details", "message", "retryable", "type"];

describeBackends("typed tasks", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("only reuses a task of the definition's own name", async () => {
    const def = defineTask<{ n: number }, number>("double");
    const opts = { key: "shared" };
    const first = await client.submit("other", {}, opts);
    const conflict = client.submit(def, { n: 1 }, opts);
    await expect(conflict).rejects.toBeInstanceOf(AlreadyExists);
    await expect(conflict).rejects.toThrow("task with key shared has name other, expected double");
    await expect(
      client.call(def, { n: 1 }, { ...opts, timeoutMs: 0 }),
    ).rejects.toBeInstanceOf(AlreadyExists);
    expect((await client.submit("double", {}, opts)).id).toBe(first.id);
    const worker = backend.worker({ pollIntervalMs: 20 });
    worker.task("parent", async (ctx) => {
      await expect(ctx.submit(def, { n: 2 }, opts)).rejects.toBeInstanceOf(AlreadyExists);
      return true;
    });
    await worker.background(async () => {
      expect(await client.call("parent", {}, { timeoutMs: 5000, pollMs: 10 })).toBe(true);
    });
    const next = await client.submit(def, { n: 3 }, { ...opts, conflict: "replace" });
    expect((await client.submit(def, { n: 4 }, opts)).id).toBe(next.id);
  });

  it("waits on the task submit returned, from the client and from a handler", async () => {
    const double = defineTask<{ n: number }, { doubled: number }>("double");
    const parent = defineTask<{ n: number }, { child: number }>("parent");
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 2 });
    worker.task(double, async (_ctx, payload) => ({ doubled: payload.n * 2 }));
    worker.task(parent, async (ctx, payload) => {
      const child = await ctx.submit(double, { n: payload.n });
      const done = await ctx.wait(child, { timeoutMs: 5_000, pollMs: 20 });
      return { child: done.status === "succeeded" ? done.result.doubled : -1 };
    });

    const done = await worker.background(async () => {
      const task = await client.submit(parent, { n: 21 });
      return client.wait(task, { timeoutMs: 8_000, pollMs: 20 });
    });

    expect(done.status).toBe("succeeded");
    if (done.status === "succeeded") expect(done.result.child).toBe(42);
  });

  it("gives a failed task an error envelope of exactly the declared fields, and no result", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    worker.task("thrown", async () => {
      throw new Error("boom");
    });
    worker.task("refused", async () => {
      throw new TaskError("no such record", { code: "not_found", retryable: false });
    });
    worker.task("settled", async (ctx) => {
      await ctx.fail("bad input", { retryable: false });
    });
    worker.task("partial", async (ctx) => {
      // An envelope with fields left out is still recorded whole.
      await ctx.fail({ code: "no_source" }, { retryable: false });
    });

    const tasks = await worker.background(async () => {
      const submitted = [
        await client.submit("thrown", {}, { maxAttempts: 1 }),
        await client.submit("refused", {}),
        await client.submit("settled", {}),
        await client.submit("partial", {}),
      ];
      return Promise.all(submitted.map((t) => client.wait(t, { timeoutMs: 5_000, pollMs: 20 })));
    });

    for (const task of tasks) {
      expect(task.status).toBe("failed");
      expect(task.result).toBeNull();
      expect(Object.keys(task.error ?? {}).sort()).toEqual(ENVELOPE_FIELDS);
      if (task.status !== "failed") continue;
      expect(typeof task.error.type).toBe("string");
      expect(typeof task.error.code).toBe("string");
      expect(typeof task.error.message).toBe("string");
      expect(typeof task.error.retryable).toBe("boolean");
      expect(task.error.details).toBeTypeOf("object");
    }
    expect(tasks[1].error?.code).toBe("not_found");
  });

  it("keeps the first attempt's error on a task that succeeded on its second", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, retryBackoffMs: 10 });
    worker.task("flaky", async (ctx) => {
      if (ctx.attempt === 1) throw new Error("first try");
      return { attempt: ctx.attempt };
    });

    const done = await worker.background(async () => {
      const task = await client.submit("flaky", {});
      return client.wait(task, { timeoutMs: 5_000, pollMs: 20 });
    });

    // Why `error` is `ErrorEnvelope | null`, not `null`, on a succeeded task.
    expect(done.status).toBe("succeeded");
    expect(done.result).toEqual({ attempt: 2 });
    expect(done.error?.message).toBe("first try");
    expect(Object.keys(done.error ?? {}).sort()).toEqual(ENVELOPE_FIELDS);
  });

  it("leaves no result on a task that was canceled after its handler returned one", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, leaseMs: 5_000 });
    let started = false;
    let release!: () => void;
    worker.task("job", async () => {
      started = true;
      await new Promise<void>((resolve) => (release = resolve));
      return { discarded: true };
    });

    const done = await worker.background(async () => {
      const task = await client.submit("job", {});
      while (!started) await new Promise((r) => setTimeout(r, 5));
      await client.cancel(task.id);
      release();
      return client.wait(task, { timeoutMs: 5_000, pollMs: 20 });
    });

    expect(done.status).toBe("canceled");
    expect(done.result).toBeNull();
  });
});
