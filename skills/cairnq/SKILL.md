---
name: cairnq
description: >-
  Use cairnq, the cross-language durable task runtime that coordinates through a
  shared database (SQLite for one host, Postgres for many). Covers the worker side
  (register handlers, run them, batch delivery), the API side (submit / call / get
  / cancel / retry by id or business key), idempotency keys, retries,
  cooperative cancel, and the at-least-once limits. Trigger when code imports
  `cairnq` (Python or TypeScript), defines a Worker or handler, calls
  submit/call/getByKey, batches tasks into one handler call, or the user mentions
  cairnq, tasks.db, a durable task queue, or an embedded SQLite job runtime.
---

# Using cairnq

## Mental model — read this first

Two processes that **never call each other**, coordinating only through one shared
database: the API `submit`s a task, the worker `claim`s and runs it, result and
state flow back through the store.

```
 API process  ─┐
               ├──  tasks.db  (SQLite, one host)  |  Postgres (many hosts)
 Worker       ─┘
```

Either side can be Python or TypeScript — only the **task name (a string)** and
JSON payload/result cross the store. `CairnQ.sqlite(path)` vs `.postgres(dsn)` is
the whole difference between backends. **TS is camelCase, Python snake_case**
(`getByKey`/`get_by_key`, `maxAttempts`/`max_attempts`); the examples below use
Python for the worker and TS for the API, but either language works on either side.

## Worker side

A handler **always** receives `(ctx, payload)` — `payload` is the whole dict.

```python
from cairnq import Worker

worker = Worker.sqlite("tasks.db", queues=["gpu"], concurrency=4, max_run_ms=600_000)

@worker.task                                # name defaults to the function name
async def summarize(ctx, payload):
    await ctx.progress(0.2, "reading")
    if await ctx.canceled():
        return
    return {"summary": await llm(payload["text"])}

worker.serve()                              # blocks; Ctrl-C / SIGTERM closes cleanly
```

TS: `worker.task("summarize", async (ctx, payload) => {…})`, or `worker.task(fn)`
→ name = `fn.name`. For a dotted/namespaced name pass it explicitly:
`@worker.task("summary.create")`.

**Options:** `queues` (`["default"]`), `concurrency` (1, also `serve(concurrency=…)`
— it counts **handler calls**, so a batch call carrying 256 tasks is one of them),
`lease_ms` (30s), `poll_interval_ms` (500ms), `retry_backoff_ms` /
`retry_backoff_max_ms` (1s doubling to 30s, jittered), `max_run_ms`,
`resources`, `on_error`. `serve()` owns the process and its signals; `run()` / `background()`
embed the worker in an event loop you manage.

**`ctx`:** `payload`, `attempt`, `maxAttempts`, `taskId`, `name`, `queue`, `metadata`, `rootId`,
`correlationId`; `await ctx.progress(value, msg)` (null = leave that field alone);
`await ctx.canceled()`; `await ctx.submit(name, payload)` for a child task
(parent/root/correlation wired automatically). Heartbeats are automatic — call
`ctx.heartbeat()` only if one step outlasts the lease.

`ctx.lostLease` / `ctx.lost_lease` goes true once the task was taken back after
this lease expired — recovered, and possibly claimed again by another worker or
by this one. A lease that merely ran out is not lost: until someone recovers the
task, the attempt still owns it and a late result is kept. Once it is lost,
nothing written after that is recorded, so a handler with
real side effects should check it and return. For cancellable I/O, TS exposes
`ctx.signal` (`AbortSignal`), Python `ctx.abort_event` (`asyncio.Event`); both
also fire when a cancel is requested, and `ctx.cancelRequested` /
`ctx.cancel_requested` is the flag for that case (`signal.reason` is a
`TaskCanceled` rather than a `LostLease`). The worker's heartbeat is what brings
the cancel in, so the signal lags the request by up to a third of the lease.

A Python handler written as a plain `def` runs on a thread and gets the same
`ctx` with blocking methods: `ctx.progress(0.5)`, `if ctx.canceled(): return`,
`ctx.abort_event.wait(timeout)` (a `threading.Event` there; a plain function
that returns a coroutine runs that coroutine on the loop, and reads the
context as an async handler does).

### Batch delivery (optional)

Register with a size and the handler is called **once with a list of contexts**
instead of `(ctx, payload)`. Use it when the work itself is batched — one
embedding call over 256 texts rather than 256 calls — and size it by what the
downstream API wants.

```python
@worker.task("embed", batch=256)
async def embed(items):                           # list[TaskContext]
    vectors = await model.embed([i.payload["text"] for i in items])
    return {item.task_id: {"vec": v} for item, v in zip(items, vectors)}
```

TS: `worker.task("embed", { batch: 256 }, async (items) => {…})`.

One rule: **when the handler returns, every task it did not settle itself is
settled by how the call ended** — returning succeeds them, throwing fails them
retryably, a non-retryable `TaskError` fails them permanently. A returned
`{task_id: result}` map fills in results. To end some differently, settle them as
you go with `await item.succeed(result)` / `await item.fail(reason,
retryable=False)`; settling twice is a no-op, so keep no bookkeeping of your own.
Everything stays per task — own lease, `attempt`, backoff, cancel flag — and one
heartbeat covers the batch. A `LostLease` raised through one item concerns that
item alone: tasks whose lease is gone are left as they are, the rest are failed
retryably like the leftovers of any other error. Writing to an item you already
settled (`progress` after `succeed`) raises `AlreadySettled`, not `LostLease`.

Each name draws its own claim quota, so `batch` and `concurrency` are independent:
`batch=256` fills at the default `concurrency=1`.

### Shared resources (optional)

When one or several handlers contend for one scarce thing — a GPU, a
single-writer index — declare its capacity once on the worker and let the names
join it:

```python
worker = Worker.sqlite("tasks.db", resources={"gpu": 1})

@worker.task("render", resource="gpu")
async def render(ctx, payload): ...

@worker.task("embed", batch=256, resource="gpu")   # composes with batching
async def embed(items): ...
```

TS: `Worker.sqlite(path, { resources: { gpu: 1 } })` +
`worker.task("render", { resource: "gpu" }, fn)`.

Capacity is a count, so two GPUs are `{"gpu": 2}`; at 1 it is mutual exclusion
across those names. A name that only needs to cap itself declares a resource of
its own. An undeclared resource raises at registration rather than
reading as unlimited. The gate is at claim, so blocked work stays `queued` and
claimable by another worker — it never sits on a lease waiting its turn.

`priority` (a submit option) holds across the names on a resource, and across
batched names: the worker claims the highest-priority due task it could run,
whichever name carries it; names at one priority take turns. It decides what is
claimed next and never interrupts a running call — at capacity 1 a
high-priority task still waits out the call in flight. A batch fills from its
own name, so a high-priority task brings that name's next tasks along.

**Per worker process, not per cluster.** Two replicas each declaring `{"gpu": 1}`
run two calls against that GPU. For one GPU, run one worker process.

A unit is refunded when the handler's own code ends, not when the worker stops
waiting for it: after `max_run_ms` the concurrency slot is free at once, but the
unit stays charged while an uncancellable sync thread (Python) or a handler
ignoring `ctx.signal` (TS) is still running. A handler that never returns keeps
its unit until the process restarts.

## API side

```ts
import { CairnQ } from "cairnq";
const tasks = CairnQ.sqlite("tasks.db");        // or CairnQ.postgres(dsn)

await tasks.submit("summarize", { text }, { key: `summary:${docId}` });   // returns at once
const result = await tasks.call("summarize", { text }, { timeoutMs: 10_000 });

const t = await tasks.getByKey(`summary:${docId}`);
if (t?.status === "succeeded") use(t.result);
```

Python exposes status checks as properties: `t.succeeded` / `.failed` /
`.canceled` / `.running` / `.queued` / `.is_terminal`.

**Full surface**, each by `task_id` or business `key`: `submit`, `get` / `getByKey`,
`getStatus` / `getStatusByKey` (id + status only, no payload — the poll read),
`list`, `wait` / `waitByKey`, `call`, `cancel` / `cancelByKey`, `retry` /
`retryByKey`, `purge`, `stats` (counts per queue × status — the dashboard read),
`queueDepth` (bounded headroom — the backpressure read).

- **`submit`:** `key`, `queue` (`"default"`), `conflict` (`reuse` |
  `reuse-succeeded` | `reject` | `replace`), `maxAttempts` (3), `priority`,
  `metadata`, `delayMs`, `expiresInMs` (a start deadline, counted from submit: a
  task no worker started in time is never run and ends `failed` with
  `code: "expired"`; a task already running is not interrupted, but one that
  goes back to the queue past the deadline — a retry, a recovered lease — is
  not started again).
- **`cancel(id, {ifQueued: true})`** cancels only a task no worker has, in one
  statement: a task back means it is `canceled` and no handler was running it; `null` means it
  is running (left untouched), terminal or unknown. Use it instead of reading
  the status and then cancelling.
- **`call(..., {cancelOnTimeout: true})`** cancels the task when the wait times
  out; `TaskTimeout` is still thrown and its `.task` is the task after the
  cancel (`canceled`, or `running` with a cancel requested; a task that
  settled just before the cancel is carried as it ended).
- **`list`:** `status`, `queue`, `name`, `rootId`, `correlationId`, `limit` (100),
  `beforeId`. Newest first. Page by passing the last task's id as `beforeId` /
  `before_id` until a page comes back empty — not with `offset`, which still
  works but reads everything it skips and repeats rows when tasks arrive between
  two pages.
- **`retry(id, {resetAttempt: true})`** restarts from attempt 0 rather than
  spending the remaining `maxAttempts` budget.
- **`retention`** on the client sweeps terminal tasks on a schedule for as long
  as the handle is open. Without it nothing removes rows, ever. A number is a
  single cutoff; the same option takes a per-status map or a list of
  `RetentionRule` (queue/status/name filters) for tiered retention. The first
  sweep runs ~30s after the handle opens, then hourly; `sweep()` on the client
  applies the rules on demand (during `close()` it deletes nothing and returns
  0, so do not read 0 as "nothing left" while shutting down).

## The non-obvious rules — where people go wrong

- **At-least-once, not exactly-once.** A worker can finish a side effect and crash
  before recording success; the task is redelivered once the lease expires. Key
  side effects on `ctx.taskId` or the business `key`.
- **`conflict: "reuse"` dedupes work *in flight*, not finished work.** It returns
  the task under the key while it is `queued`/`running`; once that task finishes
  the key is free and the next submit starts a new one. To serve a `succeeded`
  result as a cache — only safe when the key encodes the whole input — ask for
  `reuse-succeeded`. Nothing ever hands back a `failed` task; `retry` re-enqueues
  that same task if that is what you mean. A running task with a cancel request
  pending is not handed back either: under a worker it can only end `canceled`.
- **Use one task name per key when sharing definitions.** With a `TaskDef`,
  `submit`, `call` and `ctx.submit` raise `AlreadyExists` if `reuse` or
  `reuse-succeeded` would return another name. The error identifies the key
  and both names. Plain string submissions still reuse by key alone.
- **Failing a task — pick retryable or not.** `TaskError(msg)` fails
  **permanently** (`retryable=False` by default, so deterministic bugs fail fast);
  `TaskError(msg, retryable=True)` retries with backoff up to `max_attempts`. Any
  **other** exception is treated as retryable.
- **A worker only claims what it has a handler for.** Queues need not partition
  work by name — a Python and a TypeScript worker can share `default`, each taking
  only its own tasks. A worker with no handlers claims nothing.
- **Cooperative cancel.** Cancelling a *queued* task is immediate; cancelling a
  *running* one only sets a flag, so the handler must stop on its own: pass
  `ctx.signal` to its I/O (TS), wait on `ctx.abort_event` (Python), or check
  `ctx.canceled()` between steps. Cancel then beats every other outcome — the
  result is discarded, a throwing attempt or expired lease still ends
  `canceled`, never redelivered.
- **A hung handler needs `max_run_ms`.** Heartbeats renew the lease for as long as
  a handler runs, so without a ceiling a wedged one holds its task `running` and
  its concurrency slot forever (cancel can't help — cooperative checks need a live
  handler). At the ceiling the attempt is abandoned and recorded as a retryable
  `handler_timeout`, so backoff and `max_attempts` still apply.
- **Give a worker a stop grace period.** By default `stop()` (and SIGTERM under
  `serve()`) waits for running handlers forever; if the process is then killed,
  each task waits out its lease and loses an attempt. Set `stopGraceMs` /
  `stop_grace_ms` below the platform's kill timeout: handlers see
  `ctx.stopping`, and what is still running when the grace ends is returned to
  the queue with its attempt handed back (a task returned after its
  `expires_in_ms` deadline is not run again: it ends `expired`). A stopped
  worker cannot be run again — create a new one. Python's `serve()` waits
  for canceled async handlers to unwind after release, up to another
  `max_run_ms` if set or indefinitely otherwise. Embedded `run()` and
  `background()` can leave cleanup running on the host loop.
  A Python sync handler runs on a thread that cannot be
  interrupted: its task is released on time, but the process exits only when
  the thread returns, so have it check `ctx.stopping`.
- **Progress belongs to the attempt.** Anything returning a task to `queued` — a
  retryable failure, `retry`, a crash — clears `progress`/`message`. Terminal tasks
  keep them, so a failed task still shows how far it got.
- **Nothing is deleted unless you configure it.** Terminal tasks stay forever
  otherwise, which with large payloads is a disk leak, not just clutter. Set
  `retention` on the client and the sweep runs itself; `purge(olderThanMs=…)`
  stays available for an external scheduler (bounded by `limit`, 1000 per call —
  loop until it returns fewer than `limit`).
- **Blocking work must leave the loop.** The heartbeat renews leases on the
  worker's own event loop, so a handler that blocks it lets its lease expire and
  its task get recovered *while it is still running* — its result is then kept
  only if no worker recovered the task first. Python sends **sync
  handlers to a thread** automatically; blocking inside an `async` handler is the
  case nothing can save — keep synchronous work off the loop.
- **Worker errors are silent unless you ask.** `on_error` / `onError` reports what
  the run loop survived (a claim that threw, a store write that failed while
  finalizing). Task *failures* go to the DB; these do not. The hook takes two
  arguments, `(exc, info)` with `info["phase"]` and, for a task, `info["task_id"]`
  — unlike `Retention`'s one-argument `on_error`. Python rejects any other arity
  when the worker is built; a hook that raises is logged once to the `cairnq`
  logger.
- **No in-DB auth.** Any process that can open the store has full access.

## SQLite vs Postgres

Same API, same canonical SQL, one shared conformance suite — the choice is purely
operational.

- **SQLite:** one host only. WAL needs every process on one machine and a local
  disk, never a network FS. Writes serialize; a contended write waits up to
  `busyTimeoutMs` / `busy_timeout_ms` (5s) before raising `SQLITE_BUSY`, and in
  both SDKs that wait is an awaited retry rather than a blocked driver, so reads
  keep flowing through it. Built for low-write, long-running AI jobs, not a
  high-throughput MQ.
- **Postgres:** multi-host, claims with `FOR UPDATE SKIP LOCKED`, and LISTEN/NOTIFY
  wakes idle workers plus `wait`/`call` the moment a task is queued or finishes
  (polling stays as the fallback; while the push is shown to deliver, `wait`/`call` on a task
  id back it off to 5s instead of 500ms unless `maxPollMs` / `max_poll_ms` is given). Needs the optional driver (`cairnq[postgres]` / `pg`).
- **Portability:** Postgres `jsonb` rejects NUL (`\u0000`) inside strings, SQLite
  accepts it — keep NUL out of payloads meant to run on both.

## Waiting (`call` / `wait`)

`call` returns the result on success, otherwise raises/throws `TaskFailed` (read
`.code` / `.message` / `.retryable` / `.details`; raw envelope on `.error`),
`TaskCanceled`, or `TaskTimeout` — on which **the task keeps running** unless the
call passed `cancelOnTimeout` / `cancel_on_timeout`. A result nobody will read
after N ms should also carry `expiresInMs` / `expires_in_ms`, so a backlog does
not spend workers on it.

A timeout is a wait that ended, not work that was lost. Resume it with
`wait(err.taskId)`, or `waitByKey(key)` from a process that never held the id —
never by re-submitting under the key and hoping the conflict strategy hands the
finished task back. `waitByKey` re-resolves the key on each poll, so it follows a
`replace` onto the new task.

A timeout on a task still `queued` says whether anyone was there to run it:
`err.servedBy` / `err.served_by` is the number of running workers that report a
handler for that name on that queue. 0 means start a worker (or fix its queue,
its handler name, or the database it points at); anything else means the workers
are busy. Ask ahead of time with `hasWorker(name, {queue})` /
`has_worker(name, queue=...)`, or list them with `listWorkers()`. Workers report
every `presenceIntervalMs` (15 s; 0 turns it off), so one that was killed stays
listed for up to 45 s, and one on an older SDK is never listed — treat the
answer as a diagnostic, not as a guard to branch on before submitting.

## Typed tasks (optional, worth it as task types grow)

Define a name **once** and share the symbol on both ends — no `"summarize"` vs
`"sumarize"` drift, the editor finds every caller, and in TS payload and result are
fully typed:

```ts
import { defineTask } from "cairnq";
export const summarize = defineTask<{ text: string }, { summary: string }>("summarize");
worker.task(summarize, async (ctx, p) => ({ summary: await llm(p.text) }));
const { summary } = await tasks.call(summarize, { text });   // typed, no cast

// non-throwing: submit + wait keep the types, `status` narrows result / error
const done = await tasks.wait(await tasks.submit(summarize, { text }));
if (done.status === "succeeded") use(done.result.summary);
else if (done.status === "failed") log(done.error.code);       // ErrorEnvelope
```

`result` is typed only under `status === "succeeded"` (else `null`); `error` is an
`ErrorEnvelope` under `"failed"` and nullable otherwise — a task that succeeded on
a later attempt keeps the earlier attempt's error. By id or key there is no
definition to infer from: `tasks.get<In, Out>(id)` (same for `getByKey` / `wait` /
`waitByKey`).

Python: `TaskDef[dict, dict]("summarize")`, passed the same way to `@worker.task(…)`
and `call(…)`, whose return a type checker reads off the definition; `task.error`
is the `ErrorEnvelope` `TypedDict`, and `wait` takes a task or an id. Opt-in — every API still takes a plain name string, which is what a
cross-language caller uses.

## Reference

`cairnq-protocol/PROTOCOL.md` holds the contract and canonical SQL. Both SDKs load
that same SQL and pass one conformance suite against both dialects, so behaviour
matches across languages and backends.
