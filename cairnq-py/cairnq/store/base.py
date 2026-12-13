"""The storage seam.

A backend supplies three things: how to run one protocol statement, how to run
several inside a transaction, and how its dialect binds parameters. Everything
above that — the submit conflict branches, the *_by_key lookups, the recover-then-
claim sequence, the ownership-checked writes — lives here once, because those are
protocol decisions rather than storage decisions. Keeping them in one place is
what stops SQLite and Postgres from drifting apart in behavior; the shared SQL
already stops them from drifting in wording.

Users never touch a TaskStore directly — they use CairnQ / Worker / TaskContext.
"""

from __future__ import annotations

import asyncio
import json
import re
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Literal, get_args

if TYPE_CHECKING:  # import cycle: retention builds on the store it sweeps
    from ..retention import RetentionSweeper

from .._ids import new_id
from .._presence import WorkerInfo
from ..backpressure import DEFAULT_MAX_WAIT_MS, QueueDepthGate, QueueDepthLimit
from ..errors import (
    AlreadyExists,
    LostLease,
    ProtocolVersionMismatch,
    SerializationError,
    UnsupportedBackend,
    error_envelope,
)
from ..models import STATUSES, Task, TaskRef, TaskStatus, is_terminal_status

# Runs one named protocol statement and returns its rows.
Fetch = Callable[[str, dict[str, Any]], Awaitable[list[Any]]]

# Conflict is the canonical declaration; CONFLICTS derives from it (via
# get_args) so the runtime guard in submit() and the type can't drift apart
# (same pattern as TaskStatus/STATUSES in models.py).
Conflict = Literal["reuse", "reuse-succeeded", "reject", "replace"]
CONFLICTS: tuple[Conflict, ...] = get_args(Conflict)


def _reusable(conflict: Conflict, status: TaskStatus, cancel_requested: bool = False) -> bool:
    """Whether a keyed submit's strategy accepts the task the key already points
    at.

    Both reuse strategies deduplicate work that is still in play — that is what a
    key is for, and the answer cannot depend on the outcome of a task that has no
    outcome yet. They differ only on what a *finished* task means: `reuse` treats
    the key as free again, while `reuse-succeeded` reads a succeeded task as a
    cached result. Neither ever hands back a failed or canceled one, which would
    poison the key for every later submit (see PROTOCOL.md "Key conflict").

    A running task whose cancellation has been requested is the same case one
    step earlier: cancel wins over every outcome, so it can only end `canceled`,
    and handing it back would give the caller a task that is already lost.
    """
    if conflict == "replace":
        return False
    if not is_terminal_status(status):
        return not cancel_requested
    return conflict == "reuse-succeeded" and status == "succeeded"

SUPPORTED_PROTOCOL_MAJOR = 1


def check_protocol_version(version: int) -> None:
    """Refuse to run against a store whose protocol major this SDK does not
    speak. The supported major is a protocol fact, not a dialect one — every
    backend checks it here so the constant can't fork per store."""
    if version != SUPPORTED_PROTOCOL_MAJOR:
        raise ProtocolVersionMismatch(
            f"storage protocol_version={version}, SDK supports {SUPPORTED_PROTOCOL_MAJOR}"
        )


# allow_nan=False: the default encoder writes NaN/Infinity as bare ``NaN`` /
# ``Infinity`` — not JSON — which Python's lenient loads hides but JSON.parse in
# the TypeScript SDK throws on, poisoning the row for every cross-language
# reader. Compact separators match JSON.stringify, so the twins store the same
# bytes for the same value. A module-level encoder skips the fresh-encoder
# construction json.dumps pays for any non-default kwarg.
_ENCODER = json.JSONEncoder(allow_nan=False, separators=(",", ":"))


def dump_json(value: Any) -> str:
    """Encode a value for a protocol JSON column, raising SerializationError on
    anything JSON cannot represent (non-finite number, set, datetime, bytes,
    Decimal, UUID, …). Nothing whose content JSON cannot carry gets through: this
    encoder raises where the TypeScript twin needs an explicit deny-list to stop
    ``JSON.stringify`` from quietly emptying a Map or a Set into ``{}``.

    Two conversions are deliberately left alone, because JSON has no other form
    for them and both keep the value intact — only its type is narrowed. A tuple
    is written as an array (and reads back as a list), and a non-str dict key is
    written as its literal spelling: ``{1: "a"}`` is stored as ``{"1": "a"}`` and
    reads back under ``"1"``. Rejecting those would mean walking every value
    before encoding it, which measures at 55-150% on top of the encode itself —
    paid by every submit, to forbid what every JSON binding in every language
    does. See PROTOCOL.md "JSON"."""
    try:
        return _ENCODER.encode(value)
    except (TypeError, ValueError) as exc:
        raise SerializationError(str(exc)) from exc


def validate_purge_input(
    *, older_than_ms: int, status: TaskStatus | None, limit: int
) -> None:
    """Validate a purge's inputs. Shared with RetentionSweeper, which fail-fasts
    at construction on the same rules an hourly sweep would otherwise only
    surface through its on_error hook — one statement of the rules, two
    callers."""
    if older_than_ms < 0:
        raise ValueError(f"older_than_ms must be >= 0, got {older_than_ms}")
    if limit < 1:
        raise ValueError(f"limit must be >= 1, got {limit}")
    # Terminal only: purge never deletes live work, so accepting `queued` here
    # would be accepting a filter that silently matches nothing.
    if status is not None and not is_terminal_status(status):
        raise ValueError(f"status must be terminal, got {status!r}")


LEASE_EXPIRED_ERROR_JSON = dump_json(
    error_envelope(
        type="LeaseExpired",
        code="lease_expired",
        message="task lease expired and max attempts reached",
        retryable=False,
    )
)

# What a queued task becomes when its `expires_in_ms` passes unclaimed. Not
# retryable: the automatic retries are for attempts, and this task never got one
# in time.
EXPIRED_ERROR_JSON = dump_json(
    error_envelope(
        type="Expired",
        code="expired",
        message="task was not started before its deadline",
        retryable=False,
    )
)

# Strips SQL line comments, so a `:name` in a header comment isn't a parameter.
COMMENT = re.compile(r"--[^\n]*")
# A `:name` placeholder. The lookbehind spares Postgres `::type` casts.
NAMED = re.compile(r"(?<!:):(\w+)")
# An optional filter: `(:p is null or col = :p)`, with the `::type` cast the
# Postgres dialect adds to pin the parameter's type. The back-reference is what
# keeps it from matching anything else — both halves must name the same
# parameter. claim's `(:names is null or name in (…))` deliberately does not
# match: a list-valued filter is a different problem, and claim_one_name.sql is
# its answer.
#
# `<` is accepted beside `=` for list's cursor, `(:before_id is null or id <
# :before_id)`: the same defect with a range in place of a point. Left in its
# optional form the cursor is checked against every row the scan passes instead
# of being where the scan starts.
OPTIONAL_FILTER = re.compile(r"\(:(\w+)(?:::[\w\[\]]+)? is null or (\S+) (=|<) :\1\)")


@lru_cache(maxsize=None)
def _specialized(sql: str, active: frozenset[str]) -> str:
    return OPTIONAL_FILTER.sub(
        lambda m: (
            f"{m.group(2)} {m.group(3)} :{m.group(1)}" if m.group(1) in active else m.group(0)
        ),
        sql,
    )


def specialize(sql: str, params: dict[str, Any]) -> str:
    """The statement as it should run for these arguments: every optional filter
    the caller actually supplied rewritten to an equality.

    `(:p is null or col = :p)` cannot use an index. SQLite plans a statement when
    it is prepared, before any parameter has a value, so it must plan for both
    branches and settles for a scan; that is not a tuning detail but the whole
    difference between `list(root_id=…)` seeking cairnq_tasks_root_idx and
    reading the table. Postgres re-plans with the values for a statement's first
    executions and folds the branch away on its own, so this is a no-op there —
    but it costs nothing, and one behaviour is easier to reason about than two.

    Filters the caller did NOT supply are left alone rather than removed: a
    constant-true term costs a per-row evaluation the planner mostly discards,
    and leaving them keeps the parameter set identical to the file's, so the
    binding paths need to know nothing about any of this.

    Memoized on (text, which filters are active) — a small, bounded set per
    statement, reached within the first few calls and constant thereafter.
    """
    active = frozenset(
        m.group(1) for m in OPTIONAL_FILTER.finditer(sql) if params.get(m.group(1)) is not None
    )
    if not active:
        return sql
    return _specialized(sql, active)


@lru_cache(maxsize=None)
def statement_params(sql: str) -> tuple[str, ...]:
    """The parameter names a statement binds, in first-appearance order.

    Callers pass a superset of parameters and each dialect takes what its own SQL
    asks for — that is what lets one call site serve both dialects even though
    e.g. SQLite binds `:lease_until_ms` where Postgres binds `:lease_ms`. This is
    the one place that decides what counts as a parameter; both dialects' binding
    goes through it.

    Memoized on the statement text, which is loaded once and never varies: every
    dialect's binding path runs on each query, and re-scanning the SQL each time
    would put a regex sweep on the worker's poll loop.
    """
    seen: dict[str, None] = {}
    for match in NAMED.finditer(COMMENT.sub("", sql)):
        seen.setdefault(match.group(1), None)
    return tuple(seen)


#: One draw inside a `claim_session`: (names, limit) -> the rows it took.
ClaimDraw = Callable[[list[str] | None, int], Awaitable[list[Task]]]
#: The read that orders draws inside a `claim_session`: names -> the priority of
#: each name's first due task, for the names that have one.
ClaimHeads = Callable[[list[str]], Awaitable[dict[str, int]]]


class DoneWatch:
    """A subscription to one task going terminal — see
    `TaskStore.task_done_watch`. This one is for a store with no push channel:
    nothing can be missed between waits, so `wait` is the store's plain sleep."""

    def __init__(self, store: TaskStore, task_id: str) -> None:
        self._store = store
        self._task_id = task_id

    async def wait(self, timeout_ms: int) -> None:
        """Returns when the task may have gone terminal, or after `timeout_ms`."""
        await self._store.task_done_wake(self._task_id, timeout_ms)

    def close(self) -> None:
        """Stop watching. Required: a watch may hold a registration until closed."""

    @property
    def live(self) -> bool:
        """Whether a push channel is delivering this task's completion right
        now. `wait` backs off further between reads while it is, so say True
        only when a completion will cut `wait` short."""
        return False


class TaskStore(ABC):
    #: Set by use_backpressure; None means submit is ungated.
    _gate: QueueDepthGate | None = None

    def use_backpressure(
        self,
        max_queue_depth: QueueDepthLimit,
        *,
        max_queue_wait_ms: int = DEFAULT_MAX_WAIT_MS,
    ) -> None:
        """Bound how deep a queue may get before `submit` blocks. Off unless set.

        It hangs here rather than on `CairnQ` because the store is the one choke
        point every submit passes through — a handler spawning children via
        `TaskContext.submit` is the shape most likely to outrun its workers, and
        gating only the client would leave exactly that path unbounded."""
        self._gate = QueueDepthGate(
            self,
            max_queue_depth,
            max_queue_wait_ms=max_queue_wait_ms,
        )

    #: Set by use_retention; None means this store sweeps nothing.
    _sweeper: RetentionSweeper | None = None

    def use_retention(self, sweeper: RetentionSweeper) -> None:
        """Attach a retention sweep that begins when this store connects.

        It hangs here for the same reason backpressure does: the store is the one
        place every path reaches. Scheduling the sweep needs a running event loop,
        which a handle built at import time does not have, and `connect()` is
        optional — every operation connects lazily through it. Starting from the
        store is therefore the only place that cannot be skipped, and retention
        that silently depends on remembering a call is retention that silently
        does not happen. Only a CairnQ built with `retention` installs one."""
        self._sweeper = sweeper

    def _start_retention(self) -> None:
        """Called by each dialect at the end of connect(), where a loop is live."""
        if self._sweeper is not None:
            self._sweeper.start()

    # ------------------------------------------------------------ dialect seam
    # Whether this store's driver hands JSON columns back as text.
    #
    # Declared by the store rather than sniffed per value, because for a JSON
    # *string* the two wire forms are indistinguishable: the text form of
    # ``"hello"`` and the decoded form of ``"hello"`` are both ``str``, and
    # treating the decoded one as text parses it twice — ``"s3://…"`` raises,
    # ``"42"`` comes back as the int 42. See Task.from_row.
    #
    # True is the SQLite answer, and asyncpg's: both hand back JSON text.
    # PostgresStore replaces it with what its driver actually does, which it
    # measures rather than assumes — an injected executor's driver is the
    # application's choice, not cairnq's.
    _json_is_text: bool = True

    def _to_task(self, row: Any) -> Task:
        """Task.from_row, told this store's wire form. Every row in this class
        goes through here so no call site has to remember to pass it."""
        return Task.from_row(row, self._json_is_text)

    @abstractmethod
    async def connect(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def protocol_version(self) -> int: ...

    @abstractmethod
    async def _fetch(self, name: str, params: dict[str, Any]) -> list[Any]:
        """Run one protocol statement outside a transaction, connecting if needed."""

    @abstractmethod
    def _transaction(self) -> AbstractAsyncContextManager[Fetch]:
        """Run several statements atomically; yields a Fetch bound to the txn.

        The block is entered once: a backend that retries (SQLite does, on
        write-lock contention) retries only what happens before the transaction
        exists, so nothing inside the block is ever replayed. The TypeScript twin
        takes a callback and DOES replay it, so anything shared between the two —
        `claim_session`'s `plan`, above all — must still be written to survive
        running twice: derive nothing in it that the caller cannot derive again."""

    def _register_wakeable(self, queues: list[str]) -> None:
        """Tell a store with a push channel which queues this process will wait
        on, so it can buffer their notifications and ignore everyone else's. A
        store without a push channel has nothing to buffer."""

    async def _has_claimable_work(self, params: dict[str, Any]) -> bool:
        """Whether it is worth opening the claim transaction at all — the
        read-only `claimable_probe`, which every dialect ships.

        Both dialects want it, for different reasons: SQLite so an idle worker
        never takes its single write lock and idle workers stop serializing
        against each other, Postgres so an empty poll costs one statement instead
        of a transaction plus `recover_leases` plus one claim statement per
        self-limiting name. Neither reason is dialect-specific enough to live in
        a dialect: what differs is the SQL, which is where the protocol keeps
        dialect differences already. A backend whose probe would cost more than
        the claim it guards overrides this with `return True`."""
        rows = await self._fetch("claimable_probe", params)
        return bool(rows and rows[0]["has_work"])

    # ---------------------------------------------------------- wake channel
    # Wake-or-timeout contract (PROTOCOL.md "Push wakeups"): return when the
    # watched event may have happened, or after timeout_ms at the latest. The
    # default is a plain sleep — polling IS the wake mechanism; a dialect with
    # a push channel (PostgresStore, LISTEN/NOTIFY) returns earlier.

    async def claim_wake(self, queues: list[str], timeout_ms: int) -> None:
        """Returns when a task may have become claimable on one of `queues`."""
        await asyncio.sleep(timeout_ms / 1000)

    async def task_done_wake(self, task_id: str, timeout_ms: int) -> None:
        """Returns when `task_id` may have gone terminal (wait/call)."""
        await asyncio.sleep(timeout_ms / 1000)

    def task_done_watch(self, task_id: str) -> DoneWatch:
        """Start watching `task_id` for its terminal transition, ahead of the
        first status read. The watch's `wait` is `task_done_wake` that also
        returns at once when the transition was pushed since the previous `wait`
        returned — which is when the caller was busy probing, the one moment a
        wake-only API cannot cover. With no push channel there is nothing to
        miss, and this is the plain sleep."""
        return DoneWatch(self, task_id)

    # --------------------------------------------------------------- internals
    async def _owned_write(self, name: str, task_id: str, params: dict[str, Any]) -> Task:
        """An ownership-checked worker write (heartbeat/progress/succeed/complete/
        fail/release). Each statement's WHERE pins the row to `running`, this worker and —
        when the caller names one — this attempt, so 0 rows back means the task is
        no longer this attempt's: recovered, re-claimed, or settled. Every such
        write reports it the same way.

        The lease's clock is not part of it. A lease that ran out but that nobody
        has recovered still belongs to the attempt that held it, and refusing its
        write would throw finished work away for a redelivery nobody asked for.
        `attempt` is the fence that makes that safe: without it a handler left
        over from an earlier attempt could write against a later one claimed
        under the same worker id. TaskContext and the worker always pass it; it is optional on
        the store so a caller driving it directly is not broken by its absence,
        and gets the (running, worker) check alone."""
        rows = await self._fetch(name, params)
        if not rows:
            raise LostLease(task_id)
        return self._to_task(rows[0])

    # An instance method, unlike _one_ref: mapping a Task reads this store's JSON
    # wire form, and a TaskRef has no JSON column to read.
    def _one(self, rows: list[Any]) -> Task | None:
        return self._to_task(rows[0]) if rows else None

    @staticmethod
    def _one_ref(rows: list[Any]) -> TaskRef | None:
        return TaskRef.from_row(rows[0]) if rows else None

    # ------------------------------------------------------------- client side
    async def submit(
        self,
        *,
        name: str,
        require_same_name: bool = False,
        payload: dict[str, Any] | None = None,
        queue: str = "default",
        key: str | None = None,
        conflict: Conflict = "reuse",
        max_attempts: int = 3,
        priority: int = 0,
        metadata: dict[str, Any] | None = None,
        parent_id: str | None = None,
        root_id: str | None = None,
        correlation_id: str | None = None,
        #: Run no earlier than this many ms from now.
        delay_ms: int = 0,
        #: Fail the task as `expired` if no worker has started it this many ms
        #: from now. Counted from submit, like `delay_ms`, so it must exceed it.
        expires_in_ms: int | None = None,
    ) -> Task:
        # Validate up front: untyped callers otherwise only hit the strategy
        # branch on the second submit of a key, deep inside the transaction.
        if conflict not in CONFLICTS:
            raise ValueError(f"unknown conflict strategy: {conflict!r}")
        # max_attempts < 1 would still run once (claim increments before the
        # check), a silently different meaning than the number says; a negative
        # delay is always a mistake. Both fail loudly instead.
        if max_attempts < 1:
            raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")
        if delay_ms < 0:
            raise ValueError(f"delay_ms must be >= 0, got {delay_ms}")
        # A deadline at or before the task's own start could never be met: the
        # task would be submitted only to expire. That is a mistake, not a
        # request.
        if expires_in_ms is not None and expires_in_ms <= delay_ms:
            raise ValueError(
                f"expires_in_ms must be > delay_ms ({delay_ms}), got {expires_in_ms}"
            )
        # After validation and before the first write: bad arguments should fail
        # now, not after waiting out a full queue.
        if self._gate is not None and await self._gated_insert(queue, key, conflict):
            await self._gate.acquire(queue)
        task_id = new_id("task")
        ins = {
            "id": task_id,
            "name": name,
            "queue": queue,
            "payload": dump_json(payload if payload is not None else {}),
            "metadata": dump_json(metadata or {}),
            "max_attempts": max_attempts,
            "priority": priority,
            "delay_ms": delay_ms,
            "expires_in_ms": expires_in_ms,
            "parent_id": parent_id,
            "root_id": root_id or task_id,
            "correlation_id": correlation_id,
        }
        if key is None:
            return self._to_task((await self._fetch("insert_task", ins))[0])

        # A key makes submit a read-then-write, so it has to be one transaction —
        # opened by taking the key's lock, because on Postgres the transaction
        # alone is not enough: concurrent same-key submits must not both see "no
        # existing task" (see lock_key.sql; on SQLite it is a no-op).
        async with self._transaction() as fetch:
            await fetch("lock_key", {"key": key})
            existing = await fetch("get_key", {"key": key})
            if existing:
                # Read the task itself before branching: a concurrent purge
                # (which takes no key lock) may have deleted it — cascading the
                # key row away — between our statements' snapshots. A vanished
                # task means the key is free after all, whatever the strategy.
                rows = await fetch("get", {"id": existing[0]["task_id"]})
                # A queued task past its deadline is finished in every way but
                # the row: no worker will run it, and the sweep that says so
                # runs only when a worker polls. Settle it here, so the
                # strategy decides on what the task is — reusing it would hand
                # the caller a task that can only fail as expired, and
                # replacing it would record a cancel nobody asked for.
                if (
                    conflict != "reject"
                    and rows
                    and rows[0]["status"] == "queued"
                    and rows[0]["expires_at_ms"] is not None
                ):
                    # This one task, and waiting for its row: the sweep skips
                    # a row a worker is settling right now, which would read
                    # back as queued. The depth gate let this submit through
                    # as a reuse; the row it inserts takes the place of the
                    # one settled here, so the queue is no deeper for it —
                    # unless the resubmit names another queue, which then
                    # gets one row the gate did not see (the limit is soft;
                    # see QueueDepthGate).
                    await fetch(
                        "expire_one",
                        {"id": existing[0]["task_id"], "expired_error": EXPIRED_ERROR_JSON},
                    )
                    rows = await fetch("get", {"id": existing[0]["task_id"]})
                if rows:
                    if conflict == "reject":
                        raise AlreadyExists(key)
                    doomed = rows[0]["cancel_requested_at_ms"] is not None
                    if _reusable(conflict, rows[0]["status"], doomed):
                        if require_same_name and rows[0]["name"] != name:
                            raise AlreadyExists(key, actual=rows[0]["name"], expected=name)
                        return self._to_task(rows[0])
                    # The strategy declined the recorded task, so the key repoints
                    # to the fresh one inserted below. Cancel only what is still
                    # live: a terminal task has nothing to stop, and cancelling it
                    # would rewrite a settled row (and hand a `canceled` back to
                    # whoever is waiting on it).
                    if not is_terminal_status(rows[0]["status"]):
                        await fetch(
                            "cancel", {"id": existing[0]["task_id"], "if_queued": False}
                        )
            rows = await fetch("insert_task", ins)
            await fetch("upsert_key", {"key": key, "task_id": task_id})
            return self._to_task(rows[0])

    async def _gated_insert(self, queue: str, key: str | None, conflict: Conflict) -> bool:
        """Whether this submit has to wait at the depth gate: only if the queue
        is gated and the submit is going to add a row to it.

        A keyed submit often adds nothing — `reuse` hands back the task already
        under the key, `reject` raises — and making those wait out a full queue
        charges a caller for depth it does not add: a de-duplicated resubmit
        would block for `max_queue_wait_ms` and then raise QueueFull about a row
        it was never going to insert. So the key is looked up first, with the
        status-only read — which carries the cancel request too, as a running
        task that has one is not handed back and the submit inserts after all.

        It is a hint, not the decision: the transaction in `submit` re-reads
        under the key's lock and has the last word. If the task under the key
        finishes or is purged in between, the insert that follows was not gated —
        one row past a limit that is soft to begin with (see QueueDepthGate)."""
        if self._gate is None or self._gate.limit_for(queue) is None:
            return False
        if key is None or conflict == "replace":
            return True
        rows = await self._fetch("get_status_by_key", {"key": key})
        if not rows:
            return True
        doomed = rows[0]["cancel_requested_at_ms"] is not None
        return conflict != "reject" and not _reusable(conflict, rows[0]["status"], doomed)

    async def get(self, task_id: str) -> Task | None:
        return self._one(await self._fetch("get", {"id": task_id}))

    async def get_by_key(self, key: str) -> Task | None:
        return self._one(await self._fetch("get_by_key", {"key": key}))

    async def get_status(self, task_id: str) -> TaskRef | None:
        """The wait loop's probe: id + status alone, so polling a task with a
        large payload does not re-read and re-parse that payload on every beat."""
        return self._one_ref(await self._fetch("get_status", {"id": task_id}))

    async def get_status_by_key(self, key: str) -> TaskRef | None:
        """get_status, following a key instead of an id — re-resolved per call,
        so a `replace` moves the probe onto the new task."""
        return self._one_ref(await self._fetch("get_status_by_key", {"key": key}))

    async def list(
        self,
        *,
        status: TaskStatus | None = None,
        queue: str | None = None,
        name: str | None = None,
        root_id: str | None = None,
        correlation_id: str | None = None,
        before_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Task]:
        """Tasks matching the filters, newest first — by id, which is
        time-ordered. Page with `before_id`: the id of the last task of one page
        is the cursor for the next."""
        # Validate up front, like submit's conflict guard: a typo'd status
        # otherwise matches nothing and returns [] indistinguishably from
        # "no such tasks".
        if status is not None and status not in STATUSES:
            raise ValueError(f"unknown status filter: {status!r}")
        if limit < 0 or offset < 0:
            raise ValueError(f"limit/offset must be >= 0, got limit={limit} offset={offset}")
        rows = await self._fetch(
            "list",
            {
                "status": status,
                "queue": queue,
                "name": name,
                "root_id": root_id,
                "correlation_id": correlation_id,
                "before_id": before_id,
                "limit": limit,
                "offset": offset,
            },
        )
        return [self._to_task(r) for r in rows]

    async def cancel(self, task_id: str, *, if_queued: bool = False) -> Task | None:
        """Cancel a task: a queued one ends `canceled` at once, a running one is
        asked to stop. Returns the task as the statement left it, or None if it
        was already terminal or does not exist.

        `if_queued` cancels only a task no worker has. A running task is then
        left untouched and the call returns None, so a non-None answer means the
        task is `canceled` and no handler is running it — which is not "never
        ran": a task waiting for a retry is queued too, with an attempt behind
        it. The check and the cancel are one statement; reading the status
        first and cancelling after leaves room for a claim in between."""
        return self._one(
            await self._fetch("cancel", {"id": task_id, "if_queued": if_queued})
        )

    async def retry(self, task_id: str, *, reset_attempt: bool = False) -> Task | None:
        return self._one(
            await self._fetch("retry", {"id": task_id, "reset_attempt": reset_attempt})
        )

    async def cancel_by_key(self, key: str, *, if_queued: bool = False) -> Task | None:
        return await self._by_key("cancel", key, {"if_queued": if_queued})

    async def retry_by_key(self, key: str, *, reset_attempt: bool = False) -> Task | None:
        return await self._by_key("retry", key, {"reset_attempt": reset_attempt})

    async def _by_key(self, name: str, key: str, params: dict[str, Any]) -> Task | None:
        """Resolve a key to the task it currently points at, then act on that task
        — under the key's lock, so a concurrent `replace` can't repoint the key
        between the lookup and the write (the transaction alone is not enough on
        Postgres; see lock_key.sql)."""
        async with self._transaction() as fetch:
            await fetch("lock_key", {"key": key})
            existing = await fetch("get_key", {"key": key})
            if not existing:
                return None
            rows = await fetch(name, {"id": existing[0]["task_id"], **params})
            return self._one(rows)

    async def purge(
        self,
        *,
        older_than_ms: int = 0,
        queue: str | None = None,
        status: TaskStatus | None = None,
        name: str | None = None,
        limit: int = 1_000,
    ) -> list[str]:
        """Delete terminal tasks that completed more than `older_than_ms` ago and
        return their ids. Nothing else removes rows, so a long-lived database
        needs this called periodically. Bounded by `limit` to keep each sweep a
        short write; call it in a loop until it returns fewer than `limit`.

        `queue` / `status` / `name` restrict the sweep to one queue, one terminal
        status, or one task name. Retention needs are tiered — a succeeded row is
        spent once its result is consumed, while a failed one is worth keeping
        for diagnosis — and without them the shortest-lived tier sets the
        retention for every row. `queue` is the same argument one level up: a
        single installation is how this project recommends two languages
        coordinate, so it routinely carries two workloads whose rows have nothing
        to do with each other's lifetimes."""
        validate_purge_input(older_than_ms=older_than_ms, status=status, limit=limit)
        rows = await self._fetch(
            "purge",
            {
                "older_than_ms": older_than_ms,
                "queue": queue,
                "status": status,
                "name": name,
                "limit": limit,
            },
        )
        return [r["id"] for r in rows]

    async def queue_depth(self, queue: str, max_depth: int) -> int:
        """How many more tasks fit on `queue` under `max_depth` — 0 once it is
        full.

        The cheap half of backpressure: bounded at `max_depth` index entries, so
        it stays cheap to ask on every enqueue. Use it directly to shed load or
        shape a producer; `QueueDepthGate` builds the blocking form on top."""
        if max_depth < 0:
            raise ValueError(f"max_depth must be >= 0, got {max_depth}")
        rows = await self._fetch("queue_depth", {"queue": queue, "max_depth": max_depth})
        return int(rows[0]["headroom"]) if rows else 0

    async def stats(self, queue: str | None = None) -> dict[str, dict[TaskStatus, int]]:
        """Task counts per queue, keyed by status and zero-filled across all
        statuses — `stats()["default"]["queued"]` is the backlog of a queue.
        A queue appears only while it has rows; terminal tasks keep counting
        until `purge` removes them.

        `queue` restricts the aggregate to one queue, which is also what stops
        the caller paying for every other queue's rows: one installation carrying
        two workloads is the coordination this project recommends, and the
        unfiltered form reads the whole table. A named queue is always present in
        the result, zero-filled if it has no rows at all — asking about a
        specific queue and getting a KeyError would make every caller write the
        same fallback.

        Filtered or not, this COUNTS, so it costs what it counts: a whole queue,
        terminal rows included. Right for a dashboard, wrong on an interval —
        poll `queue_depth`, which is bounded, and keep this for when the real
        numbers are the point."""
        out: dict[str, dict[TaskStatus, int]] = {}
        # Seed before the query, not after: a named queue with no rows returns no
        # rows to seed from, and that is exactly the case the promise is about.
        if queue is not None:
            out[queue] = dict.fromkeys(STATUSES, 0)
        for row in await self._fetch("stats", {"queue": queue}):
            per = out.setdefault(row["queue"], dict.fromkeys(STATUSES, 0))
            per[row["status"]] = int(row["count"])
        return out

    async def list_workers(self) -> list[WorkerInfo]:
        """The workers running right now, as each last reported itself: the
        queues it claims from and the task names it has handlers for. Oldest
        first.

        A worker is listed from its first report — made before its first claim —
        until it stops, or for a few report intervals after it dies. One on an
        SDK from before workers reported, or with reporting turned off, is never
        listed though it runs tasks all the same: an empty answer means nobody
        *reports*."""
        return [WorkerInfo.from_row(row) for row in await self._fetch("list_workers", {})]

    async def worker_beat(
        self, *, worker_id: str, queues: list[str], names: list[str], ttl_ms: int
    ) -> WorkerInfo:
        """Report a worker as alive for the next `ttl_ms`, with what it serves.
        The worker's own beat calls this; see `Presence`."""
        rows = await self._fetch(
            "worker_beat",
            {"worker_id": worker_id, "queues": queues, "names": names, "ttl_ms": ttl_ms},
        )
        return WorkerInfo.from_row(rows[0])

    async def worker_gone(self, worker_id: str | None = None) -> list[str]:
        """Remove every worker whose last report has lapsed — and `worker_id`
        as well, when given: a worker that is stopping, which should not linger
        until its last report runs out. Returns the ids removed."""
        rows = await self._fetch("worker_gone", {"worker_id": worker_id})
        return [row["worker_id"] for row in rows]

    # ------------------------------------------------------------- worker side
    async def claim(
        self,
        *,
        queues: list[str],
        worker_id: str,
        lease_ms: int = 30_000,
        limit: int = 1,
        names: list[str] | tuple[str, ...] | None = None,
    ) -> list[Task]:
        """Take up to `limit` claimable tasks. `names` restricts the claim to task
        names this caller can actually run — a worker passes its registered
        handlers. Queues alone do not partition work, so without it a worker
        claims a task it cannot run and fails it permanently. None means no
        filter; an empty list claims nothing."""
        name_list = None if names is None else list(names)
        claimed = await self.claim_session(
            queues=queues,
            worker_id=worker_id,
            lease_ms=lease_ms,
            names=name_list,
            plan=lambda claim, _heads: claim(name_list, limit),
        )
        return claimed if claimed is not None else []

    async def claim_session(
        self,
        *,
        queues: list[str],
        worker_id: str,
        lease_ms: int = 30_000,
        names: list[str] | None,
        plan: Callable[[ClaimDraw, ClaimHeads], Awaitable[Any]],
    ) -> Any:
        """Open one claim transaction and let the caller draw from it repeatedly.

        The transaction is what has to live here: the read-only probe that keeps
        an idle worker off SQLite's single write lock, the `recover_leases` whose
        reclaimed leases must be visible to the claims that follow and to nobody
        in between, and the write lock itself. *What* gets claimed under it is the
        caller's business — a worker drawing a separate quota per task name is
        scheduling policy, and this layer has no vocabulary for the "handler call"
        that policy is denominated in. It knows queues, names, limits and rows.

        `plan` is handed a `claim(names, limit)` it may await any number of times,
        each a separate statement under the same lock and the same recovery, and
        each free to size itself from what the previous one returned. That
        feedback is the reason this is a callback rather than a list of quotas: a
        caller dividing a budget up front has to guess, and every share handed to
        a name with nothing queued is a slot left idle until the next poll.

        `plan` runs with the write lock held, so it must await nothing but that
        callback and `heads`.

        `plan` is also handed `heads(names)`: for each of those names that has
        a due task, the priority of the first row a draw for it would take —
        what a caller drawing several names separately needs to decide which
        draw goes first. A name with nothing due is absent from the reply.

        `names` is the union `plan` might ask for, and it filters the probe's
        queued-work arm. Lease recovery is deliberately NOT filtered by it — nor
        is the probe's expired-lease arm — because reclaiming a dead worker's task
        is every worker's job, whatever names it happens to handle. Returns None
        when the probe finds nothing claimable, in which case `plan` never runs
        and no transaction is opened."""
        # A list-valued filter cannot be read in claim order, so the planner sorts
        # every claimable row to take LIMIT of them and the claim's cost grows
        # with the backlog while it holds the transaction. Both filters therefore
        # have an equality form, picked per draw: one queue is the common
        # deployment, and one name is every per-name quota. See
        # claim_one_queue.sql and claim_one_name.sql.
        queue_list = list(queues)
        one_queue = len(queue_list) == 1
        base = {
            "queues": queue_list,
            "queue": queue_list[0] if one_queue else None,
            "names": names,
            "name": None,
            "worker_id": worker_id,
            "lease_ms": lease_ms,
            "limit": 1,
            "lease_expired_error": LEASE_EXPIRED_ERROR_JSON,
            "expired_error": EXPIRED_ERROR_JSON,
        }
        # Before the probe: a push-channel store has to know what this caller
        # waits on from its FIRST claim, not from its first empty poll.
        self._register_wakeable(queues)
        if not await self._has_claimable_work(base):
            return None
        # Recovery must share the claim's transaction: a lease reclaimed here has
        # to be visible to the claims that follow, and to nobody in between.
        async with self._transaction() as fetch:
            # Settle the queued tasks whose deadline has passed. The claims
            # below skip such rows on their own, so this is about telling
            # whoever waits, not about keeping the task from running.
            await fetch("expire_queued", base)
            await fetch("recover_leases", base)

            async def claim(draw_names: list[str] | None, limit: int) -> list[Task]:
                # A draw asking for nothing, or filtered to no names, claims
                # nothing — answer it here rather than spending a statement to
                # learn that.
                if limit <= 0 or draw_names == []:
                    return []
                one_name = draw_names is not None and len(draw_names) == 1
                if one_name:
                    statement = "claim_one_queue_one_name" if one_queue else "claim_one_name"
                else:
                    statement = "claim_one_queue" if one_queue else "claim"
                rows = await fetch(
                    statement,
                    {
                        **base,
                        "names": draw_names,
                        "name": draw_names[0] if one_name else None,
                        "limit": limit,
                    },
                )
                return [self._to_task(r) for r in rows]

            async def heads(head_names: list[str]) -> dict[str, int]:
                if not head_names:
                    return {}
                rows = await fetch("claim_heads", {**base, "names": head_names})
                return {r["name"]: int(r["priority"]) for r in rows}

            return await plan(claim, heads)

    async def heartbeat(
        self, *, task_id: str, worker_id: str, lease_ms: int = 30_000, attempt: int | None = None
    ) -> Task:
        return await self._owned_write(
            "heartbeat",
            task_id,
            {"id": task_id, "worker_id": worker_id, "attempt": attempt, "lease_ms": lease_ms},
        )

    async def heartbeat_batch(
        self,
        *,
        task_ids: list[str],
        worker_id: str,
        lease_ms: int = 30_000,
        #: The attempt each task is held on, parallel to `task_ids`.
        attempts: list[int] | None = None,
    ) -> dict[str, bool]:
        """Renew several leases in one statement. Returns `{task_id: cancel
        requested}` for the tasks this worker still holds.

        Deliberately not an `_owned_write`: ownership is per task here, so there
        is no single answer to "did it work". A task **absent** from the result
        lost its lease, and the caller decides what that means for that one task
        rather than failing the whole beat.

        It returns flags rather than `Task`s because nothing downstream needs a
        task: the caller renews leases and observes cancellation, and whole rows
        would drag every payload back on every beat for the life of the call."""
        if not task_ids:
            return {}
        if attempts is not None and len(attempts) != len(task_ids):
            raise ValueError(
                f"attempts must be parallel to task_ids: {len(attempts)} for {len(task_ids)}"
            )
        rows = await self._fetch(
            "heartbeat_batch",
            {
                "ids": list(task_ids),
                "worker_id": worker_id,
                "attempts": None if attempts is None else list(attempts),
                "lease_ms": lease_ms,
            },
        )
        return {r["id"]: r["cancel_requested_at_ms"] is not None for r in rows}

    async def progress(
        self,
        *,
        task_id: str,
        worker_id: str,
        progress: float | None,
        message: str | None,
        attempt: int | None = None,
    ) -> Task:
        return await self._owned_write(
            "progress",
            task_id,
            {
                "id": task_id,
                "worker_id": worker_id,
                "attempt": attempt,
                "progress": progress,
                "message": message,
            },
        )

    async def succeed(
        self, *, task_id: str, worker_id: str, result: Any, attempt: int | None = None
    ) -> Task:
        return await self._owned_write(
            "succeed",
            task_id,
            {
                "id": task_id,
                "worker_id": worker_id,
                "attempt": attempt,
                "result": None if result is None else dump_json(result),
                "message": None,
            },
        )

    async def complete(
        self, *, task_id: str, worker_id: str, result: Any, attempt: int | None = None
    ) -> Task:
        return await self._owned_write(
            "complete",
            task_id,
            {
                "id": task_id,
                "worker_id": worker_id,
                "attempt": attempt,
                "result": None if result is None else dump_json(result),
            },
        )

    async def release(
        self, *, task_id: str, worker_id: str, attempt: int | None = None
    ) -> Task:
        """Give a running task back unfinished: `queued` again, claimable at
        once, and with the attempt its claim counted handed back — or `canceled`,
        if a cancel was requested while it ran. What a worker does with a handler
        it has to abandon at shutdown, so that an interrupted attempt is not
        charged as a failed one. Ownership-checked like every other settlement —
        by attempt, not by the lease's clock: a stopping worker whose heartbeat
        failed still holds what nobody has recovered, and that is when giving it
        back matters."""
        return await self._owned_write(
            "release",
            task_id,
            {"id": task_id, "worker_id": worker_id, "attempt": attempt},
        )

    def _transaction_with_session(
        self,
    ) -> AbstractAsyncContextManager[tuple[Fetch, Any]]:
        """`_transaction`, but also handing out the driver's own session so the
        CALLER can run their statements in the same transaction as the
        protocol's.

        This is what lets a task's settlement and the rows that task produced
        commit together. Without it the two are separate transactions and there
        is a window where the work is durable but the task still reads as
        unfinished — a crash there costs a full recomputation on retry, and for
        non-idempotent work costs more than that.

        Optional, because the session type is the driver's, not the protocol's: a
        store with no session worth handing out does not override it, and
        `complete_in` detects that by identity rather than by calling it.
        Postgres implements it; SQLite does not.
        """
        raise UnsupportedBackend(f"{type(self).__name__} has no driver session to share")

    async def complete_in(
        self,
        *,
        task_id: str,
        worker_id: str,
        write: Callable[[Any], Awaitable[Any]],
        attempt: int | None = None,
    ) -> tuple[Task, Any]:
        """`complete`, with the caller's own writes committed in the same
        transaction.

        `write` runs first and whatever it returns becomes the task's result; the
        settlement is the last statement in the transaction. So a lost lease —
        the settlement matching no row — rolls the caller's writes back with it,
        and there is no ordering in which the work is recorded but the task is
        not.

        The settlement runs LAST rather than checking ownership up front on
        purpose: the ownership predicate lives in the protocol's complete.sql,
        and a fail-fast pre-check here would be a second copy of it, free to
        drift. The cost of that choice is that a doomed attempt does its work
        before finding out, which is the rare path.
        """
        # Existence, not behavior: mirrors the TypeScript SDK's `if
        # (!this.txWithSession)`. Catching NotImplementedError out of the call
        # would also swallow one raised from INSIDE a real implementation and
        # report it as "this backend cannot", which is a different and much more
        # confusing failure.
        if type(self)._transaction_with_session is TaskStore._transaction_with_session:
            raise UnsupportedBackend(
                "this store cannot share a transaction with the caller — "
                "complete_in requires a Postgres store (see PgExecutor)"
            )
        async with self._transaction_with_session() as (fetch, session):
            value = await write(session)
            rows = await fetch(
                "complete",
                {
                    "id": task_id,
                    "worker_id": worker_id,
                    "attempt": attempt,
                    "result": None if value is None else dump_json(value),
                },
            )
            # Rolls back `write`'s writes along with the settlement that did not
            # land.
            if not rows:
                raise LostLease(task_id)
            return self._to_task(rows[0]), value

    async def fail(
        self,
        *,
        task_id: str,
        worker_id: str,
        error: dict[str, Any],
        retryable: bool = True,
        delay_ms: int = 0,
        attempt: int | None = None,
    ) -> Task:
        try:
            error_text = dump_json(error)
        except SerializationError:
            # A failure record must never itself fail to serialize (a TaskError
            # carrying exotic details would otherwise strand the task until
            # lease expiry). Strip the envelope to its string fields and record
            # that.
            error_text = dump_json(
                error_envelope(
                    type=str(error.get("type", "TaskError")),
                    code=str(error.get("code", "task_error")),
                    message=str(error.get("message", "")),
                    retryable=retryable,
                )
            )
        return await self._owned_write(
            "fail",
            task_id,
            {
                "id": task_id,
                "worker_id": worker_id,
                "attempt": attempt,
                "error": error_text,
                "retryable": retryable,
                "delay_ms": delay_ms,
            },
        )
