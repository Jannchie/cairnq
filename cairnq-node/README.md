# cairnq (TypeScript / Node)

SQLite-first, cross-language, storage-centered durable task runtime. The
TypeScript SDK (Node ≥ 20). API and worker processes coordinate only through a
shared SQLite file.

Both drivers are optional peers — install the one you use:
`npm i better-sqlite3` for the SQLite backend, `npm i pg` for Postgres. Importing
`cairnq` loads neither, so a Postgres-only deployment builds no native module.

```ts
import { CairnQ, Worker } from "cairnq";

// Worker side — a handler always receives (ctx, payload).
const worker = Worker.sqlite("tasks.db", { queues: ["gpu"] });
worker.task("image.generate", async (ctx, payload) => {
  await ctx.progress(0.1, "starting");
  return { url: await generate(payload.prompt) };
});
await worker.serve(); // runs until SIGINT/SIGTERM, then closes the store
// Pass { stopGraceMs: 20_000 } to the worker to bound that shutdown: handlers see
// ctx.stopping, and tasks still running after 20s go back to the queue with
// their attempt handed back instead of waiting out a lease.

// API side
const tasks = CairnQ.sqlite("tasks.db");
const task = await tasks.submit("image.generate", { prompt }, {
  key: `user:${userId}:image:${requestId}`,
  queue: "gpu",
  conflict: "reuse",
});
```

Synchronous call (submit + wait):

```ts
import { TaskFailed, TaskTimeout } from "cairnq";

try {
  const result = await tasks.call("summary.create", { text }, { timeoutMs: 10_000 });
} catch (err) {
  if (err instanceof TaskFailed) log(err.taskId, err.code, err.message, err.retryable); // envelope fields
  else if (err instanceof TaskTimeout) {
    // The task keeps running — resume the wait instead of submitting again.
    const result = await tasks.wait(err.taskId, { timeoutMs: 60_000 });
    // …or tasks.waitByKey(key), from a process that never held the id.
  }
}
```

Work that is only worth doing if it starts soon:

```ts
// Nobody reads this answer after 2s: never start it late (it ends `failed`,
// code `expired`), and cancel it if the wait gives up first.
await tasks.call("embed.query", { text }, {
  timeoutMs: 2_000,
  expiresInMs: 2_000,
  cancelOnTimeout: true,
});

// Cancel only if no worker has it — one statement, no read-then-cancel race.
// null: it is running (left untouched), already finished, or unknown.
const dropped = await tasks.cancel(task.id, { ifQueued: true });
```

Inspect a task by id/key:

```ts
const task = await tasks.getByKey(key);
if (task?.status === "succeeded") use(task.result);
```

Optionally define a task once and share the symbol across both ends — no string
drift, the editor finds every caller, and payload + result are fully typed:

```ts
import { defineTask } from "cairnq";

export const summarize = defineTask<{ text: string }, { summary: string }>("summarize");

worker.task(summarize, async (ctx, payload) => ({ summary: await run(payload.text) }));
const { summary } = await tasks.call(summarize, { text }); // typed result, no cast

// without the throw: submit() and wait() carry the types, `status` narrows the task
const done = await tasks.wait(await tasks.submit(summarize, { text }));
if (done.status === "succeeded") use(done.result.summary);
else if (done.status === "failed") log(done.error.code, done.error.message); // ErrorEnvelope
```

`Task<P, R>` types `payload` and `result`; `result` is `R` only when `status` is
`"succeeded"`, and `error` is an `ErrorEnvelope` when it is `"failed"`. Reading by
id or key, name the types yourself: `tasks.get<In, Out>(id)`.

You can omit the payload when its type accepts `{}`, `undefined` or `null`.
The store uses `{}` for omitted and nullish payloads.

With a task definition, `submit`, `call` and `ctx.submit` throw `AlreadyExists`
if `reuse` or `reuse-succeeded` would return a different task name. The error
identifies the key and both names. Plain string calls still reuse by key alone.

## Running it in production

```ts
const worker = Worker.sqlite("tasks.db", {
  concurrency: 4,          // handler calls at once (a batch call counts as one)
  retryBackoffMs: 1_000,   // window doubles per attempt, capped at retryBackoffMaxMs (30s),
                           // jittered over its upper half; 0 disables
  onError: (err, info) => log.warn({ err, ...info }), // claims/writes the loop survived,
                                                      // and idle Postgres connections lost
});

// Nothing else deletes rows, so give the client a retention cutoff — it sweeps
// terminal tasks in bounded batches for as long as the handle is open. Tiered
// retention is the same option in its wider forms: a per-status map, or a list
// of RetentionRule filtering by anything purge() can (queue, status, name).
const tasks = CairnQ.sqlite("tasks.db", { retention: 7 * 24 * 3600_000 });

// Workers report the queues and names they serve (every presenceIntervalMs,
// 15s by default; 0 turns it off), so "is anyone there to run this?" has an
// answer. A wait that times out on a queued task carries it as err.servedBy.
await tasks.hasWorker("long.job", { queue: "default" });
await tasks.listWorkers();
```

A handler that does real side effects should bail out when its work has become
moot — it lost its lease (nothing it writes is recorded, and the task may be
running again) or a cancel was requested (whatever it returns, the task ends
`canceled`). `ctx.signal` aborts in both cases:

```ts
worker.task("long.job", async (ctx) => {
  const res = await fetch(url, { signal: ctx.signal }); // aborts on lease loss or cancel
  if (ctx.lostLease || ctx.cancelRequested) return;
});
```

`signal.reason` is a `LostLease` or a `TaskCanceled`. A cancel reaches the worker
on its next heartbeat (a third of the lease); `await ctx.canceled()` asks the
database at once.

## Multi-host

Same code, Postgres instead of the file — `CairnQ.postgres(dsn)` /
`Worker.postgres(dsn)`. Requires the optional `pg` peer dependency (`npm i pg`).

### Sharing the application's connection

Given a `PgExecutor` instead of a DSN, cairnq runs inside a session the
application already has — no second driver, no second pool:

```ts
import { CairnQ, type PgExecutor } from "cairnq";

const executor: PgExecutor = { /* ~30 lines over your driver */ };
const tasks = CairnQ.postgres(executor);
```

`schema` puts cairnq's tables in a schema of their own:
`CairnQ.postgres(dsn, { schema: "cairnq" })` creates it if absent and sets
`search_path` per connection. The protocol's SQL names no schema, so nothing else
changes. With your own executor the search_path is yours to set, and `schema`
becomes an assertion about where it lands.

**Every process in a deployment must agree on it.** A queue whose API and worker
resolve to different schemas is two empty queues, and — because every migration is
`create table if not exists` — both sides come up healthy, pass their protocol
version check, and never see each other's tasks. cairnq refuses to connect where
it can see that about to happen (`SchemaMismatch`); the Python SDK applies the
same rule.

Two things an adapter must get right: `int8` has to come back as a JS number
(every cairnq `*_ms` is an epoch or a counter, all inside the safe range), and
`jsonb` as an object rather than a string. An executor cairnq was handed is
never closed by cairnq.

That shared session is also what lets a task's settlement commit together with
the rows the task produced:

```ts
worker.task("render.document", async (ctx, payload) => {
  const rendered = await render(payload);
  return ctx.succeedIn(async (session) => {
    await db.withSession(session).insert(pages).values(rendered);
    return { pages: rendered.length }; // becomes the task's result
  });
});
```

Without it the two are separate transactions, and a crash between them leaves
work durable while the task still reads as running — on retry, recomputed. If
the lease turns out to be gone, the settlement matches no row and the caller's
writes roll back with it.

The protocol (schema + canonical SQL) lives in `../cairnq-protocol` and is shared
verbatim with the Python SDK. See `../cairnq-protocol/PROTOCOL.md`.
