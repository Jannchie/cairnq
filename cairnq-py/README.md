# cairnq (Python)

SQLite-first, cross-language, storage-centered durable task runtime. The Python
SDK. API and worker processes coordinate only through a shared SQLite file.

```python
from cairnq import CairnQ, Worker

# Worker side — a handler always receives (ctx, payload).
worker = Worker.sqlite("tasks.db")

@worker.task                          # registered under the function name, "create_summary"
async def create_summary(ctx, payload):
    await ctx.progress(0.2, "reading")
    return {"summary": await llm.summarize(payload["text"])}

worker.serve()                        # blocking entry point; Ctrl-C closes cleanly
# Pass stop_grace_ms=20_000 to set the time before release. Handlers see
# ctx.stopping, and tasks still running after 20s go back to the queue with
# their attempt handed back instead of waiting out a lease.

# API side (in your server) — submit returns immediately.
tasks = CairnQ.sqlite("tasks.db")
task = await tasks.submit("create_summary", {"text": text}, key=f"summary:{aid}")
```

`@worker.task` defaults the task name to the function's name. Pass a string for a
dotted/namespaced name: `@worker.task("summary.create")`.

Synchronous call (submit + wait):

```python
from cairnq import TaskFailed, TaskTimeout

try:
    result = await tasks.call("create_summary", {"text": text}, timeout_ms=10_000)
except TaskFailed as e:
    log(e.task_id, e.code, e.message, e.retryable)   # envelope fields, no e.error["code"] digging
except TaskTimeout as e:
    # The task keeps running — resume the wait instead of submitting again.
    result = await tasks.wait(e.task_id, timeout_ms=60_000)
    # …or tasks.wait_by_key(key), from a process that never held the id.
```

Work that is only worth doing if it starts soon:

```python
# Nobody reads this answer after 2s: never start it late (it ends `failed`,
# code `expired`), and cancel it if the wait gives up first.
await tasks.call(
    "embed.query", {"text": text},
    timeout_ms=2_000, expires_in_ms=2_000, cancel_on_timeout=True,
)

# Cancel only if no worker has it — one statement, no read-then-cancel race.
# None: it is running (left untouched), already finished, or unknown.
dropped = await tasks.cancel(task.id, if_queued=True)
```

Inspect a task by id/key without memorizing status strings:

```python
task = await tasks.get_by_key(key)
if task and task.succeeded:        # also .failed / .canceled / .running / .queued / .is_terminal
    use(task.result)
```

Optionally define a task once and share the symbol across both ends — the name
lives in one place (no string drift), and `call()` is typed as the task's result:

```python
from cairnq import TaskDef

summarize = TaskDef[dict, dict]("summarize")

@worker.task(summarize)            # registered under summarize.name
async def handle(ctx, payload): ...

result = await tasks.call(summarize, {"text": text})

task = await tasks.wait(await tasks.submit(summarize, {"text": text}))  # wait takes the task or its id
if task.failed and task.error:
    log(task.error["code"], task.error["message"])   # ErrorEnvelope, a TypedDict
```

With a `TaskDef`, `submit`, `call` and `ctx.submit` raise `AlreadyExists` if
`reuse` or `reuse-succeeded` would return a different task name. The error
identifies the key and both names. Plain string calls still reuse by key alone.

With a `TypedDict` payload type, pyright checks a dict literal against it. mypy
does not use one argument to type another's literal and reports `Cannot infer
value of type parameter` for `call(embed, {"text": text})`; build the payload
as its type instead — `call(embed, Embed(text=text))`, or a variable annotated
`Embed` — and both checkers type the call.

## Running it in production

When the stop grace period ends, the worker releases unfinished tasks and
cancels the async handlers. With `run()` or `background()`, keep the host loop
alive for any cleanup that still needs to run. `serve()` waits for that cleanup
before closing its loop, for up to another `max_run_ms` if set, or indefinitely
otherwise.

```python
worker = Worker.sqlite(
    "tasks.db",
    concurrency=4,            # handler calls at once (a batch call counts as one)
    retry_backoff_ms=1_000,   # window doubles per attempt, capped at retry_backoff_max_ms (30s),
                              # jittered over its upper half; 0 disables
    on_error=lambda exc, info: log.warning("worker survived %s: %s", info, exc),
)

# Nothing else deletes rows, so give the client a retention cutoff — it sweeps
# terminal tasks in bounded batches for as long as the handle is open. Tiered
# retention is the same option in its wider forms: a per-status map, or a list
# of RetentionRule filtering by anything purge() can (queue, status, name).
tasks = CairnQ.sqlite("tasks.db", retention=7 * 24 * 3600_000)

# Workers report the queues and names they serve (every presence_interval_ms,
# 15s by default; 0 turns it off), so "is anyone there to run this?" has an
# answer. A wait that times out on a queued task carries it as err.served_by.
await tasks.has_worker("long.job", queue="default")
await tasks.list_workers()
```

A **sync** handler (`def`, not `async def`) is dispatched to a thread, so the
usual shape around a blocking GPU or HTTP call keeps the worker's event loop —
and with it every lease this worker holds — alive:

```python
@worker.task("score")
def score(ctx, payload):
    return {"score": model.forward(payload["image"])}  # blocking, off the loop
```

A handler that does real side effects should bail out when its work has become
moot — it lost its lease (nothing it writes is recorded, and the task may be
running again) or a cancel was requested (whatever it returns, the task ends
`canceled`). `ctx.aborted` turns true in both cases, and `ctx.abort_event` is set:

```python
@worker.task("long.job")
async def long_job(ctx, payload):
    for chunk in chunks:
        if ctx.aborted:
            return
        await process(chunk)
```

`ctx.lost_lease` and `ctx.cancel_requested` say which. A cancel reaches the
worker on its next heartbeat (a third of the lease); `await ctx.canceled()` asks
the database at once.

A handler written as a plain `def` runs on a thread, so that blocking work does
not stall the heartbeat. Its `ctx` is a `SyncTaskContext`: the same members, with
methods that block instead of being awaited.

```python
@worker.task("render")
def render(ctx, payload):
    for i, frame in enumerate(payload["frames"]):
        if ctx.cancel_requested:
            return
        draw(frame)                       # blocking work
        ctx.progress((i + 1) / len(payload["frames"]))
```

Two members differ in kind rather than in name. `abort_event` is a
`threading.Event` there, so `ctx.abort_event.wait(timeout)` is an interruptible
sleep. `lease_lost` is still the `asyncio.Event`: a thread can read it
(`ctx.lost_lease`) but not wait on it. A plain function that runs a loop of its
own (`asyncio.run(work(ctx))`) awaits the methods from that loop as an async
handler would — every one of them, `canceled()` included: called without
`await` there, a method hands back an awaitable, which is always truthy. The
call is already on its way to the worker by then, so unlike an async handler's
un-awaited coroutine it does run; what is lost is its result, and an error it
raises (a lost lease, say) is only logged by asyncio as never retrieved.

## Multi-host

Same code, Postgres instead of the file — `CairnQ.postgres(dsn)` /
`Worker.postgres(dsn)`. Install with `pip install cairnq[postgres]`.

`schema` puts cairnq's tables in a schema of their own:
`CairnQ.postgres(dsn, schema="cairnq")` creates it if absent and sets
`search_path` on every connection. **Every process in a deployment must agree on
it** — a queue whose API and worker resolve to different schemas is two empty
queues, and both sides come up healthy. cairnq refuses to connect where it can
see that about to happen; the TypeScript SDK takes the same option and applies
the same rule.

### Sharing the application's connection

Given a `PgExecutor` instead of a DSN, cairnq runs inside a session the
application already has — no second driver, no second pool:

```python
from cairnq import CairnQ, PgExecutor

executor: PgExecutor = ...   # ~40 lines over your driver
tasks = CairnQ.postgres(executor)
```

An adapter passes rows through as its driver produced them; cairnq normalizes
what the drivers disagree about. An executor cairnq was handed is never closed
by cairnq.

That shared session is also what lets a task's settlement commit together with
the rows the task produced:

```python
@worker.task("render.document")
async def render_document(ctx, payload):
    rendered = await render(payload)

    async def write(session):
        await session.query("insert into pages (doc, n) values ($1, $2)", [...])
        return {"pages": len(rendered)}   # becomes the task's result

    return await ctx.succeed_in(write)
```

Without it the two are separate transactions, and a crash between them leaves
work durable while the task still reads as running — on retry, recomputed. If
the lease turns out to be gone, the settlement matches no row and the caller's
writes roll back with it.

The protocol (schema + canonical SQL) lives in `../cairnq-protocol` and is shared
verbatim with the TypeScript SDK. See `../cairnq-protocol/PROTOCOL.md`.
