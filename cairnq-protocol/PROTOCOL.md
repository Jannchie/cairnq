# CairnQ Protocol v1

CairnQ is a **SQLite-first, cross-language, storage-centered durable task runtime**.
API and worker processes never call each other — they coordinate only through a
shared SQLite database. This document is the canonical contract that the Python
and TypeScript SDKs implement identically.

`protocol_version = 1`

## Source of truth

- **Schema**: `migrations/<dialect>/*.sql`, applied in filename order. There is no
  separate `schema.sql`; migrations are canonical.
- **State transitions**: `sql/<dialect>/*.sql`. One statement per file, named
  (`:param`) parameters. **Both SDKs load and execute these exact strings** — this
  is the primary anti-drift guarantee now that there is no DB function layer. A
  backend selects its subtree by dialect.
- **Behavior**: `conformance/scenarios/*.json` — language-neutral step/assert data
  both SDKs run verbatim. The scenarios are **dialect-neutral**: each SDK runs the
  whole suite against SQLite, and against Postgres too when a DSN is configured.
  That is what holds the two dialects to the same behavior, not just to the same
  wording.
- **Status set**: the `status` CHECK constraint in `migrations/sqlite/0001_init.sql`
  is the canonical list of states. Each SDK declares it once (deriving its
  `TaskStatus` type from a single runtime constant — `STATUSES`) and a conformance
  check pins that set against the CHECK, so the SQL and both SDKs can't silently
  diverge.

A statement's parameters are read off its SQL text, so a caller passes one
dialect-neutral superset and each backend binds what its own dialect asks for
(SQLite `:lease_until_ms` vs Postgres `:lease_ms`, and so on). This is what lets
one implementation of each operation serve both backends.

## Conventions

- **Time**: integer epoch milliseconds in `*_ms` columns. On SQLite the SDK
  supplies `:now_ms` (same host → one clock); on Postgres every statement takes
  time from the DB clock, because processes on different machines have no clock to
  agree on. The `TaskStore` seam hides which one is in play: callers pass relative
  values (`delay_ms`, `lease_ms`, `older_than_ms`) and the dialect resolves them.
- **JSON**: `payload` / `result` / `error` / `metadata` are TEXT validated by
  `json_valid()` (SQLite) or `jsonb` (Postgres). SDKs serialize before binding and
  parse on read — parsing only when the driver returns text (a `jsonb` driver may
  return already-decoded objects). No language-private types cross the boundary (no
  pickle, no class instances, no Buffer). Large blobs go by reference (e.g.
  `{"image_url": "s3://..."}`). Values whose *content* JSON cannot carry are
  **rejected at the boundary**, never written leniently: Python's encoder would
  emit bare `NaN`/`Infinity` (which `JSON.parse` throws on) and JavaScript's
  would silently turn them into `null` — both SDKs instead raise
  `SerializationError`, and a worker records a result it cannot serialize as a
  permanent `unserializable_result` failure rather than stranding the task. The
  TypeScript SDK likewise rejects `undefined` / functions / symbols *inside
  arrays*, which `JSON.stringify` would silently write as `null`, and any object
  it would write as an EMPTY one — a non-plain object with no own enumerable
  properties (`Map`, `Set`, `Promise`, `RegExp`, `Error`, `Blob`, a class whose
  state is all private fields, …), plus any `ArrayBuffer` view, which would come
  back as an index-keyed object rather than an array. That is a rule rather than
  a list of type names on purpose: a list is only ever as current as the day it
  was written, and cannot express the private-field case at all. The Python SDK
  needs no equivalent — its encoder already raises on `set`, `datetime`, `bytes`,
  `Decimal`, `UUID` and every other type it cannot represent.

  Three JS shapes deliberately still cross, because nothing is lost: an
  undefined object property is omitted (the idiom for "absent"), a `Date` becomes
  its ISO string via `toJSON` — which is also the escape hatch for any type that
  wants to define its own JSON form — and a class instance carrying ordinary
  properties is written as those properties. The "no class instances" advice
  above is about identity, not about objects: what must not cross is a value
  whose meaning depends on its class being reconstructed on the other side.

  Two **value-preserving** conversions are deliberately NOT rejected, because
  JSON has no other form for them and Python performs them inside its C encoder,
  where policing them would cost more than the encode itself: a `tuple` becomes
  an array (and reads back as a `list`), and a non-string `dict` key becomes its
  literal spelling (`{1: "a"}` is stored as `{"1": "a"}` and reads back under
  `"1"`). Nothing is lost, but the type is narrowed — so a Python producer that
  keys a payload by anything other than `str` should expect string keys on the
  way back, in either SDK. One residual
  dialect gap: Postgres `jsonb` rejects `\u0000` inside strings while SQLite
  accepts it, so avoid NUL characters in values that need backend portability.
- **Null means "leave it alone"** on `progress`: both `progress` and `message` are
  coalesced, so `progress(0.5)` keeps the prior message and `progress(null, "msg")`
  keeps the prior fraction. Neither can be cleared once set.
- **IDs**: generated by the SDK as `task_` + 26-char Crockford base32 ULID
  (48-bit ms timestamp + 80-bit randomness, lexicographically time-sortable).
  This is the only behavior not pinned by shared SQL, so its format is asserted
  by conformance. Top-level tasks have `root_id == id`.
- **Booleans** (`retryable`, `reset_attempt`) cross as `0/1` integers on SQLite,
  whose drivers reject native booleans, and as native booleans on Postgres. Each
  dialect converts at its own binding layer.

## State machine

```
queued  -> running            (claim)
running -> succeeded           (complete / succeed, no pending cancel)
running -> failed              (fail, terminal)
running -> queued              (fail retryable & attempt<max & no pending cancel;
                                or lease recovery under the same condition)
running -> queued              (release, no pending cancel; hands the attempt back)
queued  -> canceled            (cancel)
queued  -> failed              (expire_queued, expire_one: `expires_at_ms` passed unclaimed)
running -> (cancel_requested)  (cancel; cooperative — worker exits via ctx.canceled())
running -> canceled            (complete / fail / lease recovery, when a cancel
                                was requested — cancel wins over every outcome)
failed/canceled -> queued      (retry; clears `expires_at_ms`)
terminal -> (deleted)          (purge, past a retention cutoff)
```

Terminal statuses: `succeeded`, `failed`, `canceled`.

A worker finalizes a finished handler with **`complete`** (not raw `succeed`): if a
cancel was requested while it ran, the task becomes `canceled` and the result is
discarded; otherwise `succeeded`. Raw `succeed` is a lower-level primitive that
always succeeds (used in tests / advanced flows).

**Cancel outranks every other outcome, on every path out of `running`.** Whether
the attempt returned (`complete`), raised (`fail`), or died with its worker
(`recover_leases`), a task with `cancel_requested_at_ms` set goes terminal as
`canceled` — it is never requeued. Otherwise a cancelled task whose attempt hit a
transient error would be redelivered and run again *after* the user cancelled it,
with the result thrown away at the end.

## Lease model (at-least-once)

A worker **leases** a task rather than popping it:

- `claim` sets `status=running`, `worker_id`, `lease_until_ms = now + lease_ms`,
  and `attempt += 1`. It is atomic: a single `UPDATE … WHERE id IN (SELECT … LIMIT)
  RETURNING *` run inside `BEGIN IMMEDIATE` — the SQLite equivalent of
  `FOR UPDATE SKIP LOCKED`. `SQLITE_BUSY` is waited out rather than surfaced (each
  SDK does that differently — see "Concurrency, limits & security"). Claim order is
  deterministic in both dialects: `priority desc, run_at_ms asc, id asc` — FIFO
  at millisecond granularity, with same-millisecond ties broken stably by the id
  (its random half decides, not submit order). `list` is ordered by the id
  alone, newest first — see "Operations".
  - **By `run_at_ms`, not `created_at_ms`.** The two are the same number for a
    task that was never delayed or retried (`insert_task` sets
    `run_at_ms = now + delay`), so ordinary FIFO is unchanged; they differ only
    for a task whose delivery was deferred, and there this orders by when it
    became *due*. That is both the fairer answer — a task that failed and backed
    off does not cut ahead of everything submitted while it waited — and the only
    order that puts the claimable rows at the *front* of the index range. Under
    the old ordering a not-yet-due row sorted *ahead* of every claimable one, so
    each draw walked the whole backoff pile inside the claim transaction.
    Migration `0008` also appends `id` to both claim indexes, so the tie-break no
    longer has to be sorted separately. Measured through `claim_one_queue` against
    20k queued rows backing off, one claim of one task: **1166us -> 22us** on
    SQLite 3.39.4, **3378us -> 116us** on 3.47.1, **1100us -> 72us** on 3.53.4.
    The plans differ by version — 3.39 loses the sorter, 3.53 keeps one and
    reaches the rows by skip-scan — so the ordering is what the win has in common,
    not one particular plan. The absolute cost swings more between SQLite versions
    than the fix changes it on some of them, and only the TypeScript SDK pins its
    version (better-sqlite3 bundles SQLite; the Python SDK links the
    interpreter's). Two things it does not fix: an empty
    draw still walks the range (350us there), and SQLite's `claimable_probe`, whose
    two-armed `EXISTS` cannot use the index at all, is unchanged at ~2.2ms. (The
    Postgres probe, added later, splits the arms into two `EXISTS` for exactly
    this reason and does index.) These
    are SQLite numbers; the Postgres side is reasoned, not benchmarked.
  - The rows a claim *returns* are not in claim order: the order decides which
    rows are taken, and `RETURNING` then follows the UPDATE's own visit order.
    Draw one at a time if the order matters to the caller.
- **`claim` ships as two statements, one per queue arity.** A caller watching a
  single queue uses `claim_one_queue.sql`, which filters `queue = :queue`;
  several queues use `claim.sql` and its list-valued filter. They are the same
  statement otherwise — a drift-guard test pins them to differing on exactly that
  one line — and both produce the same task, so the choice is invisible to
  behavior and to conformance. It exists because only the equality form can be
  read in `cairnq_tasks_claim_idx` order: the list form has to merge several index
  ranges, so the planner materializes and sorts every claimable row to take
  `LIMIT` of them, and claim's cost then grows with the queued backlog *inside the
  transaction that holds the claim*.
- **`claim` filters by task name, not only by queue.** `:names` carries the names
  the caller can actually run; a worker passes its registered handlers (`NULL`
  means no filter, an empty set claims nothing). Queues do not partition work by
  name, so without this a worker claims a task it has no handler for and fails it
  permanently — two workers with different handler sets on one queue destroy each
  other's tasks, which is exactly the cross-language deployment this protocol
  exists for.
- `heartbeat` extends `lease_until_ms`. All worker writes
  (`heartbeat/progress/succeed/complete/fail/release`) are **ownership-checked**:
  `status='running' AND worker_id=:worker_id AND attempt=:attempt`.
  Zero rows updated ⇒ this attempt no longer holds the task (it was recovered,
  and possibly claimed again) ⇒ the SDK raises `LostLease`.
- **Ownership is the attempt, not the lease's clock.** `lease_until_ms` decides
  one thing: when `recover_leases` may take a task back. It is not part of the
  ownership check, so a lease that ran out and that nobody has recovered is still
  its attempt's: a handler that finished late keeps its result, and a late
  heartbeat gives the lease a future again, instead of finished work being
  discarded and run a second time. What ends an attempt's ownership is always a
  change the triple can see — recovery and a retryable `fail` leave `running`,
  and the next `claim` increments `attempt`. `attempt` is the part `worker_id`
  cannot supply: the same worker can lose a task and claim it again, and a
  handler left over from the first attempt would otherwise pass the check
  against the second.

  One case the attempt does not tell apart: `retry` with `reset_attempt` starts
  the count over, so attempt numbers are used a second time. A handler left
  over from an attempt before the reset passes the check against the attempt
  of the same number after it, if the same worker claims the task again while
  that handler is still running and its context has not been flagged — the
  task ended without it (recovered and failed for good, or canceled), was
  reset by hand and claimed again, all before that worker's next heartbeat,
  which is what flags the old context. The lease clock did not close that
  window either. A caller that resets attempts on tasks whose handlers may
  still be alive should wait one heartbeat interval of that worker first — a
  third of its lease.

  `release` is the other: it hands the attempt back, so the claim after it
  counts the same number again, and under the same `worker_id` a write left
  over from the released attempt would pass the check against the new one.
  The store does not close that; the SDK does. An SDK MUST flag the context
  lease-lost before it writes the release, which refuses that attempt's later
  writes locally, and only a worker that is stopping releases — it claims
  nothing afterwards, and a worker's id is not used by another instance.
- **`:attempt` may be `NULL`, and then the check is `(running, worker_id)`
  alone.** That is for a caller that holds a task id and a worker id and nothing
  else — a test, an operator's script. An SDK's worker and task context MUST
  bind the attempt they claimed; without it a write cannot be told from one made
  by a later attempt under the same `worker_id`.
- **`lease_until_ms is not null` if and only if `status = 'running'`.** A lease
  names who is running a task right now, so every exit from `running` clears it —
  `succeed`, `complete` whichever way cancel resolves, all three `fail` branches,
  and `recover_leases` — as does `retry`. `worker_id` is what survives instead: a
  terminal row still records who ran it. The invariant is what lets
  `cairnq_tasks_lease_idx` be partial on both terms, and it is also the reading a
  caller gets from `get`, where a stale lease on a finished task is simply wrong.
- **A lost lease is a signal, not a stop.** Nothing can forcibly interrupt a
  running handler, so the SDK stops *recording* (further writes are rejected, the
  worker discards the outcome) and exposes the loss on the context —
  `ctx.lostLease` / `ctx.signal` (TS), `ctx.lost_lease` / `ctx.abort_event`
  (Python). A handler doing real side effects should check it, because the same
  task may now be running again — on another worker, or on this one. Once
  flagged, the SDK also short-circuits further owned writes locally, without
  touching the store: an attempt the SDK abandoned by itself (`max_run_ms`
  below) is still the running attempt in the store until the worker's `fail`
  lands, so only the SDK can refuse its writes. The `attempt` in the ownership
  check covers what follows: the same worker may re-claim the task
  under the same `worker_id`, and a leftover handler's write would otherwise
  pass the ownership check against the *new* attempt.
- **A worker that is stopping gives back what it cannot finish.** `release`
  (ownership-checked, like every settlement) returns a running task to
  `queued`, claimable immediately, with `attempt` decremented: the attempt the
  claim counted was interrupted, not failed, so it is not charged — which is
  what keeps a deploy from failing a task submitted with `max_attempts = 1`.
  `progress` / `message` are cleared as on any requeue and `error` is left as
  the last attempt that actually ended wrote it. `run_at_ms` is kept, so the
  task returns to the place in the queue it was claimed from rather than to
  the back — unlike lease recovery, which re-stamps it: an expired lease may
  mean the task took its worker down, an interrupted one did nothing wrong.
  A task with a cancel requested
  goes `canceled` instead, attempt unchanged: cancel wins on this path too.
  On Postgres the requeue fires `cairnq_queued`.

  A start deadline is not lifted. A released task is `queued` again, and
  `expires_at_ms` holds whenever a task is queued (see "Start deadline"): one
  that started in time and is released after its deadline is not delivered
  again and ends `failed` as `expired`, with the attempt it was handed back
  unspent. So the deploy guarantee above is for tasks without a deadline, or
  released before it; a task that must survive a deploy however long it ran
  is submitted without `expires_in_ms`.

  SDKs use it from `stop` with a grace period (`graceMs` / `grace_ms`, or the
  worker option `stopGraceMs` / `stop_grace_ms` that `serve`'s signal handling
  uses). The worker stops claiming and handlers see `ctx.stopping`; one still
  running when the grace ends is abandoned exactly as at the `max_run_ms`
  ceiling below — flagged lease-lost, its outcome discarded — and each task it
  had not settled itself is released. A task claimed by a poll that returns
  after the grace has ended is released without its handler being started.
  The grace period controls when the worker releases unfinished tasks.
  Python then cancels the async handlers. An embedded `run()` or
  `background()` can return while cleanup continues on the host loop.
  `serve()` owns its loop and waits for the canceled handlers to unwind
  before closing it. This wait lasts up to another `max_run_ms` when set
  and has no limit otherwise. The TypeScript worker signals the handlers
  and can return while they are still unwinding.
  Without a grace period a stop waits for
  its handlers without limit, as before. A release that cannot be written
  falls back to what there was before it existed: the lease expires and
  recovery redelivers the task, an attempt spent.
- **A hung handler is bounded by an SDK-side ceiling, not by the protocol.** The
  heartbeat renews the lease for as long as the handler runs, so a handler that
  never returns would hold its task `running` forever. Each SDK offers a worker
  option (`max_run_ms` / `maxRunMs`) that abandons the attempt at a wall-clock
  ceiling: the context is flagged lease-lost (Python additionally cancels the
  handler task; TS aborts `ctx.signal`), and the worker records a retryable
  `handler_timeout` failure through the ordinary `fail` statement — backoff,
  `max_attempts` and cancel-wins apply unchanged. Protocol-invisible: only
  `fail` crosses the wire.
- **A cancel request is delivered to the handler, not only answered when it
  asks.** The worker's beat already carries it back (`heartbeat_batch` returns
  `cancel_requested_at_ms` for every row it renews), so a worker learns of a
  cancel within one beat — a third of the lease — without a read of its own. An
  SDK MUST turn the first sighting, whether on a beat, on any owned write or on
  an explicit check, into the handle a lost lease raises: `ctx.signal` aborts
  with a `TaskCanceled` reason (TS), `ctx.abort_event` is set (Python; it
  supersedes the lease-only `ctx.lease_lost`), and `ctx.cancelRequested` /
  `ctx.cancel_requested` reads true from then on. Cancellation stays
  cooperative: nothing interrupts the handler, and whatever it then returns or
  throws, `complete` and `fail` finalize the task as `canceled`. The explicit
  check (`ctx.canceled()`) is the one that reads the row now rather than as of
  the last beat. Python runs a sync handler on a thread, where it cannot await;
  such a handler receives the same context with methods that block
  (`SyncTaskContext`), so the check, progress and per-task settlement are open
  to it as well.
- `heartbeat_batch` extends several leases in one statement — what a worker's
  beat actually runs, for one task or many. It is **not** ownership-checked in
  the all-or-nothing sense the singular writes are: ownership is per row, so the
  statement returns the rows this worker still holds and the caller reads the
  loss off the *absences* rather than off an error. `:attempts` runs parallel to
  `:ids` and each row is checked against the attempt named for it, since one
  worker can hold tasks on different attempts; `NULL` for the whole list checks
  `(running, worker_id)` alone, as `:attempt` does. Bind every attempt or none:
  a `NULL` for a single row is not defined, and the dialects differ on it
  (Postgres leaves that row unchecked, SQLite does not renew it). A worker holding 256 leases
  would otherwise write 256 rows every heartbeat interval — on SQLite, 256 turns
  of the single write lock for work nobody is waiting on. It returns only `id`
  and `cancel_requested_at_ms`, not whole rows: per-task cancellation still rides
  along on the write, but pulling every payload back on every beat would cost a
  megabyte a beat on a 256-task batch to learn 256 booleans.
- `recover_leases` (run just before `claim`, same transaction) reclaims expired
  running tasks: cancel requested → `canceled`; else `attempt < max_attempts` →
  back to `queued`; else → `failed` with a lease-expired error envelope.

> **At-least-once, not exactly-once.** A worker may finish external side effects
> then crash before `succeed`; after lease expiry the task is redelivered. Use
> `task_id` / `key` for idempotency on side effects.

> **Never hold a transaction while executing the task.** claim is its own short
> transaction; the handler runs transaction-free; progress/heartbeat/succeed/fail
> are each their own short write. This keeps SQLite's single-writer limit a non-issue.

## Start deadline and conditional cancel

Three ways to say "this work is only worth doing if it starts soon". They exist
because the alternative — wait, read the status, cancel if it still says
`queued` — is two statements with room for a claim between them.

**`expires_in_ms` on `submit`** stamps `expires_at_ms` (migration `0012`; null
when absent). It is a deadline for being *started*, counted from the submit like
`delay_ms`, so it must be greater than the delay; SDKs reject a value that is
not.

- A queued task at or past `expires_at_ms` is **never claimed**: all four claim
  statements filter on it, so the guarantee does not depend on anything having
  swept first.
- `expire_queued` turns such a task terminal: `failed`, with the envelope
  `{ "type": "Expired", "code": "expired", "retryable": false }` replacing any
  error a previous attempt recorded, and `attempt` left where it was. Not
  `canceled` — nobody asked for the task to stop, and a caller has to be able
  to tell the two apart. It runs at the start of the claim transaction, and
  like `recover_leases` it is not filtered by queue or name: settling an
  overdue task is every worker's job. `claimable_probe` has an arm for it, so an overdue task alone is enough
  to open the transaction. On Postgres the transition fires `cairnq_done`.
- The deadline holds **whenever the task is `queued`**, which includes waiting
  for a retry, for redelivery after lease recovery, or after a stopping worker
  gave it back (`release`): a retry that would start past the deadline is not
  delivered.
- A **running** task is unaffected. The deadline bounds the wait for a worker,
  not the work; bounding the work is `max_run_ms`.
- An explicit `retry` clears `expires_at_ms`. The deadline belonged to the
  submit, and a task retried by hand is meant to run. An SDK from before the
  column does not clear it — its `retry` never names the column — so a task
  with a deadline retried by such an SDK is expired again by the next worker
  that knows it.
- A keyed `submit` that finds its key on a queued task with a deadline runs
  `expire_one` on that task before its strategy reads it. An overdue task no
  worker has swept yet is therefore `failed`/`expired` by the time the strategy
  decides: `reuse` and `reuse-succeeded` insert a new task instead of handing
  back one that can only fail, and `replace` finds nothing left to cancel.
  `reject` raises either way and settles nothing. `expire_one` is
  `expire_queued` for a single id, and unlike it waits for a row another
  transaction holds: a task a worker's sweep is failing at that moment must
  not read back as queued. It settles no other overdue task.
- Until it is swept an overdue task is still a `queued` row, and counts toward
  `queue_depth` like any other.

The sweep is driven by workers, at the cadence of lease recovery. With no
worker polling, an overdue task stays `queued` in the table — still never
claimable — until one does; a waiter that needs an answer by a certain time
bounds its own wait as before.

An SDK older than migration `0012` does not name the column and is otherwise
unaffected, but its claim statements carry no deadline filter, so it **will run
an overdue task**. Deadlines are reliable once every worker on the installation
has been upgraded.

**`cancel` with `if_queued`** cancels only a task no worker has. The statement
matches `queued` rows alone, so a running task is left untouched — no cancel
request is recorded — and the answer is the same "no row" a terminal or unknown
task gives. A row back therefore means exactly one thing: the task is `canceled`
and no handler was running it — it was waiting for a worker, for its first
attempt or for a retry. `cancel_by_key` takes the same flag.

**`call` with cancel-on-timeout** is SDK orchestration, not a statement: when the
wait times out, the SDK issues an ordinary `cancel` (queued → `canceled`, running
→ cancel requested) and then raises the timeout it would have raised anyway,
carrying the task as that cancel left it — or as it ended, when it settled
between the timeout and the cancel: the timeout is still what the caller gets,
with a `succeeded` task's result on the snapshot.

## Key conflict (`cairnq_task_keys`)

`key` is a business-stable pointer to the *current* task; `task_id` is one
execution. On `submit` with a `key`, inside one transaction:

- `reuse` — the recorded task is still `queued`/`running` → return it (unless
  its cancellation has been requested, below). Terminal → insert a new task and
  repoint the key.
- `reuse-succeeded` — as `reuse`, and a `succeeded` task is returned too (result
  and all). `failed`/`canceled` → insert a new task and repoint the key.
- `reject` — key exists → raise `AlreadyExists`, whatever the task's state.
- `replace` — cancel the existing task if it is still live, insert a new one,
  repoint the key.

When a caller supplies a **task definition** (`TaskDef`), both SDKs MUST
check the recorded task's name inside the transaction before returning it
under `reuse` or `reuse-succeeded`. A mismatch raises `AlreadyExists` with
the key, recorded name and expected name. The task and key stay unchanged.
This applies to `submit`, `call` and child submissions. A plain string
keeps key-only reuse. The check applies only when returning an existing
task, so it does not prevent `replace` or insertion after a terminal failure.

**A strategy that declines the recorded task repoints the key**, and the write
that follows is identical for all three: insert, `upsert_key`. Only a *live*
task is cancelled on the way — a terminal one has nothing to stop, and
re-cancelling it would rewrite a settled row.

**Every keyed operation (submit-with-key and the `*_by_key` ops) takes
`lock_key` as the first statement of its transaction.** The transaction alone
is not enough on Postgres: under READ COMMITTED there is no row to lock when
the key does not exist yet, so two concurrent same-key submits would both see
"no existing task" and both insert. The Postgres dialect locks with
`pg_advisory_xact_lock` on the key's hash; SQLite's `lock_key.sql` is a no-op
because `BEGIN IMMEDIATE` already serializes every keyed transaction. A new
dialect MUST ship a `lock_key.sql` with equivalent serialization.

**A purged task frees its key.** The key row cascades away with the task
(`ON DELETE CASCADE`; the cascade finds it through `cairnq_task_keys_task_idx`,
migration `0011`, because neither dialect indexes the referencing side of a
foreign key on its own and each deleted task would otherwise read the whole key
table), so a later keyed submit inserts a new task under that
key, whatever the conflict strategy — and an implementation must re-read the
task inside the keyed transaction, treating a vanished task as "key free"
(on Postgres a concurrent purge can remove it between the transaction's
statement snapshots). Pinned by `key_reuse_after_purge`.

> **Reusing a terminal task is opt-in.** A key that matched a `failed` task and
> handed it back would be permanently poisoned: every later submit under that key
> replays the same failure, and nothing but `purge` ever clears it. So `reuse`
> deduplicates work that is *in flight* — the double-submit, the retried
> request — and a finished task means the key is free. Reusing a `succeeded`
> result is a cache, correct only when the key encodes the whole input, so it is
> spelled out: `reuse-succeeded`. No strategy ever hands back a `failed` or
> `canceled` task; `retry` / `retry_by_key` re-enqueue that same task when the
> caller means to.
>
> Pinned by `key_reuse_terminal`, `key_reuse_succeeded` and `key_reuse_failed`.

> **A cancel-requested task counts as finished.** A `running` task with
> `cancel_requested_at_ms` set has one possible ending under a worker — it
> settles through `complete`, where cancel wins over every outcome — so `reuse`
> and `reuse-succeeded` treat it as they treat a `canceled` one: insert a new
> task and repoint the key. Handing it back would give the caller a task that is
> already lost, and every submit under that key would keep receiving it until
> the handler noticed. `reject` still raises: the key exists.
>
> Two consequences. The doomed task's handler runs until it notices, so for
> that span **two handlers of one key can be running**: a key deduplicates
> submits, it is not a lock on the work. And the doomed task keeps the
> `cancel_requested_at_ms` of its first request — `cancel` on a running task
> that was already asked does not move it.
>
> Pinned by `key_reuse_cancel_requested`.

## Operations

Client-side (API role): `submit`, `get`, `get_by_key`, `get_status`,
`get_status_by_key`, `list`, `stats`, `queue_depth`, `cancel`, `cancel_by_key`,
`retry`, `retry_by_key`, `purge`, plus SDK-orchestrated `wait` / `wait_by_key` /
`call` (polling loops over the statements above, not statements of their own).
Worker-side: `claim` (and its
`claim_one_queue` / `claim_one_name` / `claim_one_queue_one_name`
specializations), `claim_heads` (the read a worker orders separate draws by —
see "A claim draws a separate quota per name"), `heartbeat`, `heartbeat_batch`, `progress`, `complete`,
`succeed`, `fail`.

Also worker-side: `release`, which gives a running task back unfinished (see
"Lease model").

Connect-time, run by both SDKs before any of the above: `protocol_version` (the
version guard), `installations` (the schema guard — see "Schema" below) and, on
Postgres, `lock_migrations` (the cold-start lock — see "Schema" below).
None is a state transition: the first two are reads the SDK makes on the way up,
the third a lock held for the length of one transaction.

Beside the task table: `worker_beat`, `worker_gone` and `list_workers`, which
keep and read `cairnq_workers` — see "Worker presence" below. None of them
touches a task.

`stats` is the one aggregate read: task counts grouped by queue and status
(`stats.sql`). SDKs zero-fill the statuses a queue has no rows in; a queue with
no rows at all does not appear. Terminal tasks keep counting until `purge`
removes them, so the numbers describe the database, not just the live backlog.
An optional `queue` narrows the aggregate to one queue — unfiltered it reads
every row in the table, and one installation is how this protocol expects two
languages to coordinate, so a caller should not have to pay for the other
workload's backlog. A named queue is the one exception to "a queue with no rows
does not appear": it is always present, zero-filled, because asking about a
specific queue and getting nothing back would make every caller write the same
fallback. Filtered or not, `stats` counts what it reports and so costs what it
counts — it is the dashboard read, not the poll-loop read.

`queue_depth` is the bounded one, and the read behind backpressure: it returns
**headroom** — how many more tasks fit on one queue under a caller-supplied
`max_depth` — rather than a depth. Wrapping the count in a `LIMIT :max_depth`
subquery is what makes it affordable to ask often: it reads at most `max_depth`
index entries off `cairnq_tasks_claim_idx`, where `stats` aggregates the whole
table. Headroom saturates at 0 rather than going negative. It counts `queued`
only: a running task already has a worker and is bounded by that worker's
concurrency, so the backlog worth pushing back on is work nobody has picked up.
Delayed tasks (`run_at_ms` in the future) count — they are queued work that will
run, and excluding them would let an unbounded pile of them through a gate.

`claim` first runs a read-only `claimable_probe`; only if it reports work does it
open the claim transaction (`expire_queued` for queued tasks past their start
deadline + recover expired leases + claim). Both dialects ship
one, for different reasons. On SQLite it keeps idle workers off the single write
lock — the reason the probe exists at all. On Postgres readers don't block
writers and `FOR UPDATE SKIP LOCKED` makes concurrent claims non-contending, so
nothing is being protected; what the probe saves there is the poll itself. An
empty poll otherwise opens a transaction, runs `recover_leases`, and then runs
one claim statement per self-limiting name, so a worker declaring a dozen such
names spends a dozen statements to learn there is nothing to do — and on Postgres
the empty poll is the common case exactly because LISTEN wakes the worker for the
other one. The Postgres statement is two separate `EXISTS` rather than one select
with an `OR`, so each arm can choose its own index (`cairnq_tasks_claim_idx` for
the queued arm, `cairnq_tasks_lease_idx` for the lease arm); the SQLite twin's
single two-armed `EXISTS` is the shape that cannot. Neither probe makes an empty
poll free: the queued arm still walks its range when every row in it is backing
off. What it removes is the transaction and the other statements.

The write transaction may run a claim statement **more than once**, each with its
own name filter and `limit` — that is how a worker gives each task name its own
quota (see "Batch delivery"). One probe and one `recover_leases` still cover them
all; what varies is how many draws follow and under which filter.

`claim` has three specializations, picked per draw, each swapping a list-valued
predicate for an equality: `claim_one_queue`, `claim_one_name`, and
`claim_one_queue_one_name`. They exist because a list-valued filter cannot be read
in claim order — the planner sorts every claimable row to take `LIMIT` of them, so
the draw's cost grows with the backlog while it holds the transaction. The name
variants are what let `cairnq_tasks_claim_name_idx` (migration `0006`) be used at
all: an `IN`/`= any` name filter does not reach it even for a single-element list,
so without them a draw for a name with **nothing** queued walks the entire
claimable backlog. Measured on SQLite at a 20k backlog: 1116us for that draw
against the old index, 1446us via `json_each` against the new one, **8.8us** via
the equality. A draw with no name filter or a list-valued one still reads
`cairnq_tasks_claim_idx` and is unaffected.

The four are byte-for-byte derivable from `claim.sql` — a drift-guard test asserts
each differs only on the predicates it specializes, so `claim.sql` stays the
source and the rest are re-derived when it changes.

`purge` is the only operation that deletes. Nothing else ever removes a row, so a
long-lived database grows without bound unless the application calls it on a
schedule. It deletes **terminal** tasks past a retention cutoff, bounded by a
`limit` so a large backlog drains in short writes rather than one long one; a
purged task's `key` pointer goes with it via `ON DELETE CASCADE`. Optional
`queue` / `status` / `name` filters bound a sweep to one queue, one terminal
status, or one task name — retention needs are tiered (a succeeded row is spent
once its result is consumed; a failed one is worth keeping for diagnosis), and
without them the shortest-lived tier would set the retention for every row.
`queue` is that argument one level up: a single installation routinely carries
two workloads whose rows have nothing to do with each other's lifetimes — an RPC
result read once, a durable job's log kept for a week — and one cutoff for both
is one of them being wrong. Both SDKs build tiered retention on this: a rule runs
one filtered purge per entry, and a per-status cutoff map is the common case of
that spelled shorter.

Reaching those filters' indexes takes more than the indexes. `(:p is null or
col = :p)` cannot use one: SQLite plans a statement when it is prepared, before
any parameter has a value, so it must plan for both branches and settles for a
scan. Every optional filter in the protocol had this — `purge`'s and `stats`'s,
and `list`'s five, whose four indexes from `0001` had never been read since the
day they shipped.

So the SDKs **specialize** instead: before running a statement, each rewrites the
optional filters the caller actually supplied to equalities (`specialize` in each
store's base, memoized on the text and on which filters are active — a small
bounded set per statement). Filters the caller left out stay as they are; a
constant-true term is cheap and leaving it keeps the parameter set identical to
the file's. Postgres re-plans with the values for a statement's first executions
and folds the branch away by itself, so specialization is a no-op there; it runs
anyway, because one behaviour is easier to reason about than two.

This is a different problem from the one `claim`'s variants solve. There the
filter is list-valued (`name in (…)` over a JSON array or an array parameter) and
no rewrite of the same text helps — the statement itself has to be a different
one, which is why `claim_one_name.sql` and its siblings are files rather than a
derivation. An optional filter needs only its own text back with one branch
removed.

`name` gains nothing from any of this in `purge`: no index covers it, so it is a
residual predicate whichever form it takes. The plans are pinned by tests rather
than by these paragraphs (`test_query_plans.py`).

**`list` returns tasks newest first, ordered by `id desc`.** An id is a ULID, so
that is creation order to the millisecond — by the clock of the SDK that minted
it, with tasks of one millisecond in the order their random halves sort — and it
is the one order an index already holds: the primary key. The first page of an
unfiltered `list` therefore costs its `limit`. Ordered by `created_at_ms`, which
no index covers, it cost a sort of the whole table.

Paging is by cursor. `before_id` restricts the result to tasks whose id sorts
before it, so the id of the last task of one page is the cursor for the next,
and an empty page is the end. The cursor is a position, not a reference: the
task it names may have been purged since. Two things follow that `offset` cannot
offer. A page costs the same wherever it is, being a seek to the cursor rather
than a walk past everything before it; and tasks submitted while a caller pages
do not move the pages still to come, because a new id sorts after every cursor
handed out before its millisecond. (Within one millisecond the order of ids is
random, so a task minted in the same millisecond as the cursor's can land on a
later page; and an SDK whose clock runs behind mints ids that sort earlier
than their arrival, so a task from one can land among pages already read.
Nothing is skipped or returned twice either way.)
`offset` is still accepted, alone or after a cursor, and still reads and
discards what it skips.

The cursor is an optional filter like the others and is specialized like them:
supplied, `(:before_id is null or id < :before_id)` runs as `id < :before_id`.
Left in its optional form it would be a per-row check on a scan from the newest
task down — the walk the cursor exists to avoid.

A filter keeps both properties. `status`, `queue` and `name` each have an index
of the filter's column followed by the id (migration `0014`), so a `list` by
one of them is found by the filter and is already in the order it is returned
in: the first page costs its `limit` and a cursor page is a seek, whether the
value is on every task or on ten, and whether or not the planner has statistics
— pinned by test. `correlation_id` has the same kind of index for a different
reason: most tasks have none, SQLite's average for the column counts the NULLs,
and on that estimate a cursor page of a chain walked the primary key instead.
`root_id` usually matches a handful of rows and every task has one; it keeps
its one-column index, under a cursor too, and sorts what it matches — so a
page of one root's tasks costs the size of that root's tree, which is felt
when a single root fans out to tens of thousands of tasks.

Several of `status`, `queue` and `name` together have no index of their own.
The planner reads through one filter's index and checks the others row by row,
or seeks a claim index and sorts what matched, and SQLite chooses by each
column's average selectivity, not by the values asked for. A combination that
is rare among the rows it reads through — `failed` tasks of a busy queue, read
through the queue's index — costs a walk of that filter's rows: about 60 ms
where the queue holds 67k of 200k tasks, and up to one pass over the table
when the filter read through is `succeeded`. Postgres keeps counts per value
and can read through the rarer filter.

`get_status` / `get_status_by_key` are the **status-only probes** behind the wait
loop: `id` and `status` alone, because a waiting caller asks nothing but "is it
finished yet" and re-reading the whole row would drag the payload back — and
re-parse it — on every poll beat for the life of the wait. (`get_status_by_key`
also returns `cancel_requested_at_ms`, for the depth gate of a keyed submit: a
running task with a cancel request is not reused, so that submit inserts and
has to wait like any other insert.)

`wait` and `call` are **SDK-orchestrated polling** over those probes: the interval
starts at 100ms and grows 1.5× to a 500ms ceiling (the caller may move both ends;
the defaults are the contract), so a short task stays responsive while a long wait
doesn't re-read every 100ms for an hour. Where a push covers the wait the default
ceiling is 5s instead (see "Push wakeups"). The full row is read only once the probe
reports a terminal status — and read *again through the probe's own path*
(`get` / `get_by_key`), so a row purged or a key repointed between the two reads
means the wait simply continues. This is the only non-SQL operation, read-only.
`call = submit + wait`; on timeout it raises `TaskTimeout(task_id=...)` and **the
task keeps running**. The error carries a task snapshot read on the timeout path,
and its message says what state the task was stuck in (never claimed / queued /
still running) — diagnostic text each SDK composes for itself, not part of the
contract.

For a task that timed out still `queued`, the SDK also reads who was there to run
it and puts the count on the error as `served_by` / `servedBy` (see "Worker
presence"): 0 is "no running worker reports a handler for this name on this
queue", anything else is "they are busy, or the task is behind a backlog".

## Batch delivery

A task name may be registered for **batch delivery** (`batch=N` / `{ batch: N }`),
where the handler is called once with a list of up to N contexts instead of once
per task. It is an SDK-side delivery decision — nothing about a task row says it
was delivered in a batch — but both SDKs must implement it identically, so the
contract is here.

The rule is one sentence: **when the handler returns, every task it did not
settle itself is settled by how the call ended.**

| handler | leftover tasks |
| --- | --- |
| returns | `succeeded` |
| throws / raises anything — Python's `CancelledError` included, when the handler raised it rather than the worker | retryable `fail`, each with its own backoff |
| throws / raises `TaskError(retryable=false)` | permanent `fail` |
| throws / raises `LostLease` | retryable `fail` for every task **except those whose lease is lost**, which are left alone |

`LostLease` is the one error that is about a single task. It means a write
through one context was refused because that task is no longer this worker's,
so nothing more can be recorded for it — and nothing is. The same holds for
every context flagged lease-lost by then, whichever of them the error came
through: the heartbeat may have found several gone. It says nothing about
the rest of the batch, which are not known to have lost their leases and are
failed like the leftovers of any other error — a write the store refuses in its
turn for a task that has lost it since. (An SDK that instead records nothing for the whole
call leaves them `running` with no heartbeat until each lease expires.) A write
to a task the handler itself already settled is a different thing and has its
own error, `AlreadySettled`: the task was finished, not taken, and the context
is not marked lease-lost.

A returned map of `task_id -> result` fills in results for the leftovers; anything
else returned is ignored, and unmentioned tasks succeed with no result.

Why the escape hatch exists: a batch of 256 routinely ends with several distinct
outcomes at once — some tasks succeed, some fail permanently for their own reason,
some are worth retrying — and neither a single return value nor a single raise can
say that. So a handler may finalize one task at a time (`ctx.succeed(...)` /
`ctx.fail(...)`, also available in single-task delivery, where they mean "settle
early"). **Settling twice is a no-op, not an error** — the SDK owns that
bookkeeping so a handler never has to carry a `finalized_ids` set of its own.

Everything else stays per task, because these are ordinary tasks that happened to
arrive together: each has its own lease, `attempt`, backoff, cancel flag and error
record. Consequences worth stating:

- The **heartbeat is one loop for both modes** — a single-task handler is the
  one-element case — and it renews only tasks still in play. A settled task is
  terminal, so re-leasing it would write against a row nobody owns; that is also
  why an absence only counts as lease loss after re-checking `settled`, since the
  handler may have finalized the task while the beat was in flight, which takes
  the row out of `running` and out of the reply. A task genuinely missing lost
  its lease, and only *that* context is flagged — its neighbours run on.
- `max_run_ms` / `maxRunMs` bounds **the whole call**, and on expiry every context
  in it is flagged lease-lost before the leftovers are failed, so a handler that
  survives cancellation cannot settle any of them behind the worker's back.
- A **`resource` unit follows the handler, not the call.** Abandoning a call (at
  `max_run_ms`, or when a stop's grace period ends) frees its concurrency slot
  immediately, but the handler's code may still be running — a thread cannot be
  cancelled, and a promise cannot be stopped from outside. The unit it was
  charged is refunded only when that code returns, so a resource of capacity 1
  stays mutual exclusion across a timeout instead of admitting a second handler
  beside the abandoned one. The cost is deliberate: a handler that never returns
  keeps its unit for the life of the process.
- A worker's **`concurrency` counts calls, not tasks**: a call carrying 256 tasks
  is one of them, so batch size is independent of it and `batch=256` fills at
  `concurrency=1`. Counting tasks instead welds the two together — a full batch
  becomes unreachable unless `concurrency` is raised to match, which also
  authorizes that many concurrent calls for every *other* name on the worker.
- **A claim draws a separate quota per name.** One `limit` over the whole name set
  cannot express "up to 256 embed, up to 4 of everything else": a claim is
  filtered by queue and name set, *not* by delivery mode, so a single limit sized
  for the widest batch lets a queue holding unbatched work start that many calls.
  Which names get their own draw is the part both SDKs must agree on, because a
  user comparing them can observe it: **a name draws separately if it sets
  `batch` or joins a `resource`; every other name shares one draw.** The
  draws run **in one transaction**, after a single `recover_leases`, so the split
  costs one statement per draw, not one transaction per draw, and the read-only
  probe still keeps an idle worker out of a write transaction entirely.
- The **call budget is spent against what each draw actually claimed**, inside
  that transaction — which is why the store exposes the transaction and the
  worker spends the budget, rather than the store being told a quota per name. A
  budget divided up in advance would hand shares to names with nothing queued and
  leave those slots idle until the next poll.

  Draw order is an SDK scheduling choice, not a contract — it leaves no trace in
  the database and conformance cannot observe it. Worth stating anyway, because
  it decides **how far `priority` reaches**. The claim statement orders rows
  inside one draw, so on its own `priority` compares tasks whose names share a
  draw and says nothing between two names that draw separately — which means
  giving a name a `batch` or a `resource` would silently change what its
  priority is compared against. Both SDKs close that gap: when more than one
  draw could claim, they first read `claim_heads` — for each name, the priority
  of the first due row its draw would take — and give the next **call** to the
  draw that leads, reading that draw's head again before the call after it. One
  call at a time, because a draw that took everything it had room for would
  carry the rows behind its head along: a `query` at 10 with a backlog at 0
  would take two free units from an `ingest` at 5. A task at priority 10 is
  therefore claimed before a task at 0 whenever one worker could run either,
  whichever names they carry; a draw with no due row is skipped rather than
  executed empty, and the last draw left with anything due takes the rest of
  the budget in one statement. What it does not do is preempt, or split a
  batch: a call already running finishes first, and a batch is filled from its
  own name, so a high-priority task in a batched name rides with the tasks
  next in line for that name, whatever their priority — one call's worth.
  The heads are read before the claims and not locked, so between workers
  the order is as good as the read: when another worker takes a head in
  between, this one's draw takes the next due row of that name instead —
  whatever its priority — or comes back empty. One call out of order at
  most for each name in a poll, and never a task claimed twice.

  Between draws at the same priority, an SDK
  serving them in a fixed order lets the first name take the whole budget every
  poll and starves the rest behind its backlog, so both SDKs here serve the draw
  that has gone longest without claiming a row first — longest since its last
  call, so two names that share three free slots start A, B, A and then B, A,
  B. Only a draw that claimed
  something gives up its place: one passed over because its resource was at
  capacity, or because nothing of its was queued, is still first when that
  changes. A draw waiting on a resource at capacity is also left out of the
  probe's name filter, so work this worker cannot start right now does not open
  a transaction on every poll for the length of the call holding the resource.
  A handler may be registered while the worker runs: the draws are rebuilt from
  the registrations, and a handler, `batch` or `resource` given then binds the
  tasks claimed from the next poll on — a task a claim already in flight took
  was claimed under the registrations that claim started with, and is split
  into calls, charged to a resource and run by them.
- A batch is **never padded**: a chunk goes to the handler at whatever size the
  claim produced. Waiting to fill one would trade latency for a batch size the
  backlog will supply on its own when it is large enough to matter.

## Worker presence

A task nobody claims is `queued` and stays so, whether no worker handles its name
or every worker that does is busy. The task table cannot tell the two apart: a
worker leaves no trace in it until it claims something. So each worker reports
itself in a table of its own, `cairnq_workers` (migration `0013`), one row per
running worker:

| Column | |
|---|---|
| `worker_id` | the id the worker claims under — what `locked_by` holds |
| `queues` | the queues it claims from |
| `names` | the task names it has handlers for |
| `started_at_ms` | its first report |
| `heartbeat_at_ms` | its latest report |
| `alive_until_ms` | until when that report stands |

Three statements, none of which reads or writes a task:

- **`worker_beat`** upserts the row: `queues`, `names` and `heartbeat_at_ms` are
  replaced, `alive_until_ms` becomes now + `ttl_ms`, and `started_at_ms` is set
  only by the first report.
- **`worker_gone`** deletes the row of `worker_id` when one is given, and in
  every case the rows whose `alive_until_ms` has passed. It returns the ids it
  removed.
- **`list_workers`** returns the rows whose `alive_until_ms` is still ahead,
  oldest first. A lapsed row is not listed whether or not anything has removed
  it yet, so the answer does not depend on when a sweep last ran.

The clock is the lease clock: the database's on Postgres, the SDK's on SQLite.
On SQLite the processes sharing a file are therefore assumed to share a clock,
as they do on one host: a process whose clock runs ahead by most of a report's
lifetime would sweep away the rows of workers that are still running, until
their next report puts them back.

What a worker does with them is the same in both SDKs:

- It reports **before its first claim**, then every `presence_interval_ms` /
  `presenceIntervalMs` (default 15 000), each report standing for three
  intervals — a worker has to miss two in a row before it reads as gone while it
  is running. Each report is followed by a `worker_gone` with no id, which is
  what removes the rows of workers that died: they have no owner left to do it.
- When it stops it calls `worker_gone` with its own id as soon as it has left
  the claim loop, so a worker that stopped cleanly is delisted at once, while
  one that was killed stays listed until its last report lapses (45 s at the
  default). A run that fails is delisted like one that stopped. A run that is
  cancelled (Python: the task awaiting `run()`) cannot wait on the store: it
  stops reporting at once and its row lapses like a killed worker's.
- The report runs on its own timer, **not in the claim path**. An idle SQLite
  worker polls without taking the write lock at all (`claimable_probe`), and a
  report per poll would give that back; on the timer it costs two single-row
  writes per interval per worker.
- A report that fails is handed to `on_error` / `onError` with phase `presence`
  and retried by the next one. No task depends on it.
- An interval of 0 turns reporting off. The worker runs tasks all the same and
  is not listed.

**Presence is advisory.** Nothing in `claim`, lease recovery or any state
transition reads `cairnq_workers`; a row that is wrong or missing costs a
diagnostic, never a task. A dead worker's tasks come back through their leases
exactly as before.

The readers are `list_workers`, `has_worker(name, queue?)` — whether a listed
worker has `name` among its names, and `queue` among its queues when one is
given — and the timeout path of `wait` described under "Operations": one
`list_workers` read, only when a wait has timed out on a task still `queued`. A
read that fails leaves `served_by` null and the `TaskTimeout` otherwise as it
was.

What the answer does not cover:

- A worker on an SDK older than migration `0013`, or one with reporting turned
  off, claims and runs tasks without ever being listed. "No worker reports this
  name" is therefore strong evidence, not proof.
- A worker that died is listed until its last report lapses.
- `names` is what the worker had registered at its latest report, so a handler
  registered afterwards shows up one interval later.

The table is bounded by the number of workers and is outside `purge` and
retention. If no worker ever runs again, the rows left behind stay in the table
and are never listed.

## Push wakeups (Postgres only)

Migration `0003_notify` installs a row trigger that emits `pg_notify` on the
status transitions that matter to a sleeper: **`cairnq_queued`** (payload: queue
name) when a task becomes claimable-soon — inserted queued, or requeued by a
retryable fail / retry / lease recovery — and **`cairnq_done`** (payload: task
id) when a task reaches a terminal status. The trigger lives in the database, so
every writer wakes listeners, whichever SDK or version wrote the row.

The channel names — these two, and `cairnq_probe` below — are
**database-scoped**, not schema-scoped — that is how
Postgres NOTIFY works, and no `search_path` changes it. So two cairnq
installations in different schemas of ONE database hear each other: a queue name
they happen to share (`default`, most likely) wakes the other's workers. Nothing
breaks, because a wakeup is only ever a hint — the claim that follows re-reads
the rows and finds none of its own — but each foreign submit costs the other
installation one wasted poll. Give the two installations distinct queue names, or
separate databases, if that traffic matters.

SDKs use it strictly as an **accelerator**: the worker's idle sleep and
`wait`/`call`'s poll sleep end early when a matching notification arrives, and
that is the entire contract. NOTIFY reaches only currently connected listeners
and carries no durability, so both loops keep their poll interval as the
fallback — the poll also drives lease recovery and delayed (`run_at`) tasks,
which no notification announces. A store that cannot LISTEN (e.g. behind a
transaction-mode pooler) silently stays a pure poller. Correctness never
depends on a notification being delivered; a lost one costs one poll interval
of latency, nothing else. SQLite has no push channel — a shared file has no
reliable cross-process notification primitive — and keeps the identical polling
behavior it always had. Purely additive: `protocol_version` stays 1.

The SDK-side seam is a pair of store methods with a wake-or-timeout contract:
`claim_wake(queues, timeout)` resolves when a task may have become claimable
**on one of the given queues** (the `cairnq_queued` payload is filtered against
them, so a worker is not woken by other queues' traffic), and
`task_done_wake(task_id, timeout)` when that task may have gone terminal. Both
resolve after the timeout at the latest; the default implementation is a plain
sleep — polling *is* the wake mechanism. A custom store may override them, but
nothing may ever *require* a wake to arrive.

A wait loop alternates a status read with a wake, and `cairnq_done` is sent
once: a task that finishes while the loop is reading has notified nobody by the
time the loop starts waiting. So `wait` subscribes before it reads —
`task_done_watch(task_id)` opens a watch whose `wait(timeout)` returns at once
when the notification arrived since the previous wait returned — and a
completion that lands mid-read costs one extra read instead of one poll
interval. A wait that follows a key learns the id from a read, so the read that
resolves the key (or finds it repointed) is repeated once with the watch open —
on every store, SQLite included, where it is one extra status read per wait.
A watch opened before the LISTEN subscription is up is marked when it comes up,
so its next wait returns at once: what finished in between notified nobody.

With the push live, the poll under a wait on a task id is only a guard against a
notification that never arrives — a listener connection that died without
reporting it — so its default ceiling rises from 500ms to 5s, which is then the
most such a wait can be late by, for a tenth of the reads. A listener is proven
once, when it connects, and nothing sent on it afterwards: one that dies
without the driver noticing (an idle connection dropped by a NAT or a load
balancer) leaves every wait in that process on the 5s guard until the
connection is seen to fail — and a connection that only listens sends
nothing, so with no TCP keepalive on it that can be the rest of the process's
life. Waits stay correct, each up to 5s late. That includes a
handler's `ctx.wait`, which takes no `max_poll_ms` / `maxPollMs` to name another
ceiling with; the client's `wait` and `call` do. The watch reports
whether it is covered (`live`), and the longer nap is taken only on that word:

- **Live means shown to deliver, not subscribed.** A LISTEN that was accepted
  proves nothing: a pooler in transaction mode takes it and hands the
  notifications to nobody, and every wait would then be up to 5s late instead
  of 500ms. Each new listener is therefore sent one notification from another
  connection, on a channel of its own — **`cairnq_probe`**, payload
  `probe:<uuid>` — and the push counts as live once the listener has handed
  it back. One that never does stays on the 500ms ceiling for its lifetime.
  The probe stays off `cairnq_done` because every payload there is a task id
  to whoever listens: other SDK versions, and a consumer's own `LISTEN`. A
  store ignores a probe that is not the one it is waiting for, which is what
  another store's is.
- A ceiling the caller names is used as is, pushed or not.
- The listener must have been up before the status read as well as after it: one
  that came up mid-read may have missed the completion the read did not see
  either. A listener that drops marks every open watch, so the first wake after
  a reconnect returns at once and the status is read again.
- A wait that follows a key keeps the 500ms ceiling. `cairnq_done` announces a
  task finishing, not a key being repointed: after a `replace` of a running
  task the key already names the new task while the old one is still winding
  down, and only the poll finds that out.
- A watch with no push behind it (SQLite, an executor that cannot LISTEN, a
  custom store that does not say otherwise) is never `live`.

Retries carry **exponential backoff with equal jitter**: the window is
`min(cap, base * 2^(attempt-1))` and a failed attempt is requeued uniformly in
its upper half, `now + [w/2, w)` (SDK defaults: 1s base, 30s cap, 0 disables).
The jitter matters most at the cap: without it, a fleet whose tasks have all
reached `cap` retries on a single beat forever. The half-window floor keeps
jitter from ever shortening a retry to less than half the plain backoff.
The delay is the SDK's decision — the protocol only carries `:delay_ms` on `fail`.

`progress` / `message` describe the attempt in flight, so **every path back to
`queued` clears them** — a retryable `fail`, `retry`, and `recover_leases`. A
terminal record keeps them, as the history of how far the last attempt got.

Per-statement parameters are documented in the header comment of each
`sql/<dialect>/*.sql` file.

## Schema (Postgres only)

The canonical SQL names no schema. Which one a statement resolves in is the
connection's `search_path`, which makes it **out-of-band configuration**: two
processes handed the same DSN can still land in different schemas.

That is not a benign difference. Every migration is `create table if not exists`,
so the process that lands somewhere else does not fail — it builds a second,
empty installation, and its `protocol_version` check passes against the
`cairnq_meta` it just created. An API and a worker split this way agree about
everything except *where*, both report healthy, and no task ever crosses.

Both SDKs therefore take a `schema` option, meaning **the schema cairnq's tables
live in**, and each does one of two things with it:

- given a DSN, cairnq owns the connection: it creates the schema if absent and
  sets `search_path` on every connection in the pool;
- given an executor the caller built, cairnq only asserts that the connection
  resolves there.

And both run `installations.sql` once at connect, before migrations, to look
*outside* their own `search_path` — the only vantage point from which the split
is visible at all. Where `schema` was not given, a connection about to create a
second installation beside an existing one raises `SchemaMismatch` rather than
succeeding into a queue nobody else can see. Naming `schema` explicitly is both
the fix for the ambiguous case and the confirmation for the legitimate one (two
applications, one database, a cairnq each).

Recording the schema in `cairnq_meta` and comparing it against
`current_schema()` looks like the cheaper guard and is not one: `cairnq_meta`
lives *inside* the schema, so each side reads the row it wrote itself and both
comparisons pass.

## Error envelope

Errors stored in `error` and surfaced by SDKs are JSON, never a language
exception object:

```json
{
  "type": "RateLimitError",
  "code": "rate_limited",
  "message": "model provider rate limited the request",
  "retryable": true,
  "details": { "provider": "openai" }
}
```

SDKs wrap a terminal `failed` task's envelope as `TaskFailed` (both SDKs), with
the envelope's fields unpacked onto the exception and the id of the task that
failed beside them. Both export the shape itself as `ErrorEnvelope`, the type of
a task's `error`. A `failed` task always has one; a task in any other status may
still carry the envelope of an earlier attempt, since only `retry` clears it.

Errors the *worker* survives — a `claim` that threw, a store write that failed
while finalizing — are not task state and never reach the database. They go to the
SDK's `on_error` / `onError` hook, which is the only place an operator learns a
worker is limping: the run loop reports and carries on either way. The hook is
called with the error and `{phase, task_id?}`; an SDK that can check the hook's
arity up front should refuse one it could not call (Python does, at
construction), because a hook that fails on every call reports nothing and
looks the same as a healthy worker. `phase` is `claim` or `execute` in both
SDKs. The Node SDK adds `connection`, for a pooled Postgres connection lost
while idle: its driver raises that as an event with no statement to carry it,
where the Python driver drops the connection silently and has nothing to
report.

## Concurrency, limits & security

CairnQ targets same-host coordination. Know the edges:

- **One writer at a time.** SQLite (WAL) allows concurrent readers but a single
  writer. `claim` / `submit` / worker writes are short transactions, but under
  many writers they serialize. The `claimable_probe` keeps *idle* workers off the
  write lock; busy workers still contend.
- **A contended write waits up to `busyTimeoutMs` (default 5s), then raises
  `SQLITE_BUSY`** — without stalling the caller's event loop. The two SDKs reach
  that differently, and deliberately: aiosqlite waits on its own connection thread,
  so Python keeps a real `busy_timeout`, while better-sqlite3 would block the only
  thread there is, so the TypeScript SDK sets `busy_timeout = 0` past the open path
  and retries on an awaited backoff instead. Statement execution stays synchronous
  either way, on the order of microseconds. Both SDKs also serialize their own
  operations in-process (one connection behind a lock), so a transaction can't be
  interleaved with another operation. Both are fine for low-write, long-running AI
  workloads; neither is a high-throughput MQ.
  - Writes already waiting on that lock are **group-committed**: whoever gets the
    lock runs all of them in one transaction. Nothing waits to form a batch, so
    there is no added latency, and a lone write on an idle store is still its own
    transaction. It raises concurrent write throughput several-fold (`bench/sweep`
    sweep A: 2.5k to 20k no-op tasks/s at concurrency 64 in TypeScript) because the
    cost being shared is the WAL commit, not the statement.
  - What that trades is **atomicity granularity**: two callers' writes now land
    together or not at all. Nothing observable follows from it — a batch lost to a
    crash is a redelivery, which at-least-once already allows — and no caller is
    told its write succeeded before the COMMIT that made it durable. A statement
    that fails on its own still fails only its own caller.
  - Postgres does none of this and needs none of it: there is no in-process lock to
    queue behind, and per-transaction durability cost is `synchronous_commit`, which
    belongs to the server rather than to this SDK.
- **Planner statistics keep themselves current.** Both SDKs revisit them after
  migrating and once a minute per connection thereafter, because without
  `sqlite_stat1` the planner passes over the partial index lease recovery depends on
  — and a worker that started against an empty database would otherwise plan as if
  it were still empty for the days its connection lives. A never-analyzed table gets
  an explicit `ANALYZE cairnq_tasks`; after that it is `PRAGMA optimize`, which
  decides for itself whether an ANALYZE is warranted — a 10x change in either
  direction, on SQLite 3.46+ — so the interval buys no-ops rather than work. Prepared
  statements pick up the new plans on their own: ANALYZE bumps the schema cookie and
  SQLite re-prepares them.
  - The explicit bootstrap is **not** redundant. Before SQLite **3.46** `PRAGMA
    optimize` skips a table with no `sqlite_stat1` entry entirely, whatever mask it
    is given, so it can never produce the first statistics. That is the SQLite most
    distro Pythons link (Ubuntu 24.04 ships 3.45.1), while better-sqlite3 bundles a
    newer one — so without the bootstrap the index would be live in TypeScript and
    dead in Python, by accident of packaging rather than by design.
  - 3.46 also made the reanalysis test two-sided. Older builds reanalyze on growth
    only, and only past roughly 24x, so there a large purge leaves the statistics
    overestimating until the table grows back into them — which at least errs toward
    using an index.
- **Watching several queues costs a sort per claim.** Only the single-queue claim
  reads the index in claim order (see the lease model above), so a worker with two
  or more queues pays a sort proportional to the queued backlog on every claim, and
  pays it while holding the claim transaction. Measured through the SDK against a
  batch backlog of 500 / 5k / 20k queued tasks: 281µs / 953µs / 2972µs per claim,
  versus 236µs / 287µs / 360µs for one queue. Prefer one queue per worker and use
  `names` to partition work; reach for several queues when you need cross-queue
  priority in one claim, and keep the backlog in mind if you do. `bench/sweep`
  sweep D re-derives these, so they can be re-checked after a SQLite or driver
  upgrade rather than trusted indefinitely.
- **Same host only (SQLite).** Do not put the database on a network filesystem and
  do not share the file across machines — WAL requires processes on one host. For
  multi-host, use the Postgres backend, which takes time from the DB clock and
  claims with `FOR UPDATE SKIP LOCKED`.
- **Unbounded growth without `purge`.** Terminal tasks are kept forever until the
  application deletes them. Budget for a retention sweep — it costs latency, not
  just disk: on Postgres the lease-recovery pass that precedes every claim joins
  against the table, and the planner cannot estimate how many leases have expired
  (the cutoff is a runtime value), so it scans. Measured with 20k leases in flight:
  1.5ms on a 20k-row table, 25ms once 300k terminal rows have piled up behind them.
  Retention is the lever there, not an index.
- **A queue depth limit is a soft limit.** The gate behind `max_queue_depth` sits
  on the store, so every submit passes it — including `TaskContext.submit`, the
  fan-out path a handler uses to spawn children. It is a `queue_depth` read
  followed by an `insert_task` other producers can interleave with, and each
  producer holds a grant of up to 64 submits on one probe's word, so N producers
  can overshoot the limit by up to (N-1) * 64 tasks. Making it
  exact would mean putting the depth predicate inside `insert_task`'s
  transaction, which is an unbounded scan on the hot path of every submit and
  turns concurrent submits into lock contention — a steep price for a bound whose
  whole purpose is approximate. Size the limit for the pushback you want, not as
  a capacity assertion.

  The gate is passed only by a submit that inserts a row. A keyed submit resolves
  its key first (the status-only read) and skips the gate when `reuse` /
  `reuse-succeeded` would reuse the recorded task (subject to the name check
  under the lock) or `reject` will raise:
  de-duplicated work adds no depth, so a full queue has nothing to push back on.
  That lookup is a hint taken outside the key's lock; if the recorded task
  finishes or is purged before the transaction re-reads it, the insert that
  follows is ungated. That is one row per key each time the race is lost, and
  it comes on top of the overshoot above rather than out of it: the bound stays
  soft, by a little more.
- **No in-database authorization.** Unlike a Postgres role model, any process that
  can open the SQLite file has full read/write access and executes SQL directly.
  Protect the file with OS permissions; treat DB access as full trust.

## Versioning

`cairnq_meta` holds `protocol_version` and `schema_version`. On startup an SDK
reads `protocol_version` and refuses to run if its supported major differs.

Adding a **statement** moves neither number. Statements live in the SDK (vendored
from `sql/<dialect>/` at publish time), not in the database, so a new one is
available the moment the SDK carrying it is installed, and an older SDK against a
newer database simply has no such statement to call and needs none — `queue_depth`
was added this way. `schema_version` moves only for a migration, i.e. something
that changes the tables; `protocol_version` moves only for a change to the
contract that an existing SDK could get wrong.

Ordinals are **one sequence shared by both dialects**, so a dialect may have no
file at an ordinal — `0003` is the Postgres-only LISTEN/NOTIFY trigger, and SQLite
goes 0001, 0002, 0004, 0005, 0006, 0007, 0008, 0009, 0010, 0011, 0012, 0013, 0014. A migration that closes an ordinal sets
`schema_version` to it in *every* dialect it ships in, so the two never report
different numbers for the same schema. (`0003` predates this rule and sets nothing, which is why both dialects
read 2 until 0004 takes them to 4.)

Migrations are applied in filename order and recorded in `cairnq_migrations`
(name primary key). The check and the apply share **one write transaction** —
`BEGIN IMMEDIATE` on SQLite, an exclusive table lock on Postgres — so two
processes cold-starting on the same database can't both decide a migration is
unapplied and both run it. Each runs at most once, which is what lets a future
non-idempotent migration (e.g. `ALTER`) be safe.

On Postgres the table lock cannot cover the ledger's own creation, since it is a
lock on the table being created, and `create table if not exists` is not safe to
race: two sessions can both find the name missing, and the loser fails on the
catalog's unique index rather than being told the table exists. So the ledger —
and the schema, where the SDK creates one — is created in a transaction that
first runs `lock_migrations`, a transaction-scoped advisory lock on a fixed key.
Every SDK must take it through that statement: SDKs locking different keys do
not exclude each other.
