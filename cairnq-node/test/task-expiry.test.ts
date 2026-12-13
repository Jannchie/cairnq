/**
 * "Not worth doing unless it starts soon", said three ways:
 *
 *  - `expiresInMs` at submit: a task no worker started in time is never handed
 *    to a handler and ends `failed` with code `expired`;
 *  - `cancel(id, { ifQueued })`: cancel a task only if no worker has it, decided
 *    in the statement itself rather than by a read that a claim can outrun;
 *  - `call(..., { cancelOnTimeout })`: a caller that stops waiting takes its
 *    task with it.
 *
 * The state transitions are pinned for both SDKs by the conformance scenarios
 * (expiry_*.json, cancel_if_queued.json). What is here is the part a scenario
 * cannot express: a real worker, a real handler, and the client's own errors.
 *
 * The Python twin (tests/test_task_expiry.py) asserts the same behaviors.
 */

import { beforeEach, expect, it } from "vitest";

import { type CairnQ, TaskFailed, TaskTimeout } from "../src/index.js";
import { describeBackends } from "./backends.js";
import { allTerminal, sleep, waitFor } from "./helpers.js";

let client: CairnQ;

describeBackends("task expiry and conditional cancel", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("never runs a task whose deadline passed before a worker came up", async () => {
    const ran: string[] = [];
    const worker = backend.worker({ pollIntervalMs: 20 });
    worker.task("job", async (ctx) => {
      ran.push(ctx.taskId);
      return {};
    });

    const late = await client.submit("job", {}, { expiresInMs: 60 });
    const plain = await client.submit("job", {});
    await sleep(200);

    await worker.background(async () => {
      await waitFor(() => allTerminal(client, [late.id, plain.id]), 5_000);
    });

    expect(ran).toEqual([plain.id]);
    const settled = (await client.get(late.id))!;
    expect(settled.status).toBe("failed");
    expect(settled.attempt).toBe(0);
    expect(settled.error).toMatchObject({ code: "expired", retryable: false });
  });

  it("reports an expired task to its caller as TaskFailed with code expired", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    let ran = false;
    worker.task("job", async () => {
      ran = true;
      return {};
    });

    // Submitted and waited on before any worker exists; the worker that comes
    // up after the deadline is what settles it.
    const pending = client.call("job", {}, { expiresInMs: 60, timeoutMs: 5_000 });
    const outcome = pending.then(
      () => null,
      (err: unknown) => err,
    );
    await sleep(200);
    const err = await worker.background(() => outcome);

    expect(err).toBeInstanceOf(TaskFailed);
    expect((err as TaskFailed).code).toBe("expired");
    expect(ran).toBe(false);
  });

  it("lets a task that started in time finish after its deadline", async () => {
    const worker = backend.worker({ pollIntervalMs: 20, concurrency: 2 });
    let started = false;
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    worker.task("slow", async () => {
      started = true;
      await gate;
      return { done: true };
    });
    worker.task("probe", async () => ({}));

    let id!: string;
    await worker.background(async () => {
      // Connection setup must not consume the task's start deadline.
      await client.call("probe", {}, { pollMs: 10 });
      id = (await client.submit("slow", {}, { expiresInMs: 500 })).id;
      await waitFor(() => started, 5_000);
      await sleep(600);
      // Claimed after the deadline: the claim transaction that took it also
      // swept for expired tasks, with `slow` still running.
      const swept = await client.submit("probe", {});
      await waitFor(() => allTerminal(client, [swept.id]), 5_000);
      expect((await client.get(id))!.status).toBe("running");
      release();
      await waitFor(() => allTerminal(client, [id]), 5_000);
    });

    const final = (await client.get(id))!;
    expect(final.status).toBe("succeeded");
    expect(final.result).toEqual({ done: true });
  });

  it("rejects a deadline the task could never meet", async () => {
    await expect(client.submit("job", {}, { expiresInMs: 0 })).rejects.toThrow(/expiresInMs/);
    await expect(client.submit("job", {}, { expiresInMs: 100, delayMs: 100 })).rejects.toThrow(
      /expiresInMs/,
    );
    expect(await client.list()).toEqual([]);
  });

  it("leaves a running task alone under cancel ifQueued", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    let started = false;
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let sawCancel = true;
    worker.task("job", async (ctx) => {
      started = true;
      await gate;
      sawCancel = await ctx.canceled();
      return { ok: true };
    });

    const task = await client.submit("job", {});
    await worker.background(async () => {
      await waitFor(() => started, 5_000);
      expect(await client.cancel(task.id, { ifQueued: true })).toBeNull();
      release();
      await waitFor(() => allTerminal(client, [task.id]), 5_000);
    });

    expect(sawCancel).toBe(false);
    expect((await client.get(task.id))!.status).toBe("succeeded");
  });

  it("cancels a queued task under cancel ifQueued, so it never runs", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    const ran: string[] = [];
    worker.task("job", async (ctx) => {
      ran.push(ctx.taskId);
      return {};
    });

    const dropped = await client.submit("job", {});
    const canceled = await client.cancel(dropped.id, { ifQueued: true });
    expect(canceled?.status).toBe("canceled");

    const kept = await client.submit("job", {});
    await worker.background(async () => {
      await waitFor(() => allTerminal(client, [kept.id]), 5_000);
    });
    expect(ran).toEqual([kept.id]);
  });

  it("cancels a task nobody picked up when call times out with cancelOnTimeout", async () => {
    const err = await client
      .call("job", {}, { timeoutMs: 80, pollMs: 10, cancelOnTimeout: true })
      .then(
        () => null,
        (e: unknown) => e,
      );

    expect(err).toBeInstanceOf(TaskTimeout);
    const timeout = err as TaskTimeout;
    expect(timeout.task?.status).toBe("canceled");
    expect((await client.get(timeout.taskId))!.status).toBe("canceled");
  });

  it("reports a task that settled before the cancel as it ended", async () => {
    // The cancel returns null for a task that is already terminal — one that
    // settled between the wait's last poll and the cancel. The snapshot the
    // wait took still says queued then, and is not what the caller should be
    // told.
    const wait = client.wait.bind(client);
    client.wait = (async (id: string, opts?: Parameters<typeof wait>[1]) => {
      try {
        return await wait(id, opts);
      } catch (err) {
        if (err instanceof TaskTimeout) await client.cancel(id);
        throw err;
      }
    }) as typeof client.wait;

    const err = await client
      .call("job", {}, { timeoutMs: 80, pollMs: 10, cancelOnTimeout: true })
      .then(
        () => null,
        (e: unknown) => e,
      );

    expect(err).toBeInstanceOf(TaskTimeout);
    expect((err as TaskTimeout).task?.status).toBe("canceled");
  });

  it("asks a running handler to stop when call times out with cancelOnTimeout", async () => {
    const worker = backend.worker({ pollIntervalMs: 20 });
    let observed = false;
    worker.task("slow", async (ctx) => {
      const deadline = Date.now() + 3_000;
      while (Date.now() < deadline) {
        if (await ctx.canceled()) {
          observed = true;
          return {};
        }
        await sleep(10);
      }
      return {};
    });

    let timeout!: TaskTimeout;
    worker.task("probe", async () => ({}));
    await worker.background(async () => {
      await client.call("probe", {}, { pollMs: 10 });
      const err = await client
        .call("slow", {}, { timeoutMs: 200, pollMs: 10, cancelOnTimeout: true })
        .then(
          () => null,
          (e: unknown) => e,
        );
      expect(err).toBeInstanceOf(TaskTimeout);
      timeout = err as TaskTimeout;
      await waitFor(() => allTerminal(client, [timeout.taskId]), 5_000);
    });

    expect(timeout.task?.status).toBe("running");
    expect(timeout.task?.cancel_requested_at_ms).not.toBeNull();
    expect(observed).toBe(true);
    expect((await client.get(timeout.taskId))!.status).toBe("canceled");
  });

  it("leaves the task queued when call times out without cancelOnTimeout", async () => {
    const err = await client.call("job", {}, { timeoutMs: 60, pollMs: 10 }).then(
      () => null,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(TaskTimeout);
    expect((await client.get((err as TaskTimeout).taskId))!.status).toBe("queued");
  });
});
