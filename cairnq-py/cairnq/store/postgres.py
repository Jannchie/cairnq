"""PostgresStore — the Postgres dialect of the shared cairnq-protocol SQL.

Everything protocol-shaped lives in TaskStore; this file is only what Postgres
does differently: an asyncpg pool, `:name` -> `$n` translation, and time taken
from the DB clock (`now()`) instead of from the SDK, which is what makes this
backend multi-host — unlike SQLite it coordinates API and worker processes across
machines, with no shared clock to agree on. claim uses FOR UPDATE SKIP LOCKED, so
unlike SQLite it does not need claimable_probe to keep idle workers off a write
lock — it runs one anyway, to keep an empty poll from costing a transaction plus
a statement per self-limiting name.

asyncpg is an optional dependency (install ``cairnq[postgres]``); it is imported
lazily in __init__ so the rest of the SDK works without it."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator
from functools import lru_cache
from typing import Any

from ..errors import SchemaMismatch
from .._sql import load_migrations, load_statements
from .pg_executor import ListenUnavailable, PgExecutor, PgSession
from .pg_pool import check_schema_name, create_pool_executor
from .base import (
    COMMENT,
    NAMED,
    DoneWatch,
    Fetch,
    TaskStore,
    check_protocol_version,
    specialize,
    statement_params,
)

# Notification channels, emitted by the 0003_notify trigger.
QUEUED_CHANNEL = "cairnq_queued"
DONE_CHANNEL = "cairnq_done"
# Where a listener is sent the proof that it delivers (see _prove_push). A
# channel of its own: everything on cairnq_done is a task id to whoever listens
# there, other SDK versions and a consumer's own LISTEN included.
PROBE_CHANNEL = "cairnq_probe"

# Backoff between attempts to (re)connect the LISTEN connection after a
# transient failure. Doubles per failure up to the cap; polling covers the gap.
LISTENER_RETRY_MS = 1_000
LISTENER_RETRY_MAX_MS = 30_000


@lru_cache(maxsize=None)
def positional_statement(sql: str) -> tuple[str, tuple[str, ...]]:
    """The rewritten SQL and the order its `$n` slots must be filled in.

    Translates the protocol's named-parameter SQL (`:name`) into asyncpg
    positional placeholders (`$1`), collapsing each DISTINCT name to ONE slot —
    statements reuse a name across CASE branches / IS NULL guards (e.g. list.sql).
    Which names count as parameters is `statement_params`' decision, shared with
    the SQLite binding path so the two can't disagree about, say, a `::type` cast.

    Memoized on the statement text, which is loaded once and never varies: this
    runs on every query, including the worker's poll loop, for a result that
    cannot have changed.
    """
    order = statement_params(sql)
    slot = {name: i + 1 for i, name in enumerate(order)}  # 1-based $n
    return NAMED.sub(lambda m: f"${slot[m.group(1)]}", COMMENT.sub("", sql)), order


def to_positional(sql: str, params: dict[str, Any]) -> tuple[str, list[Any]]:
    """The statement's rewritten text plus this call's values, in slot order.
    Names the statement does not use are simply not bound, so callers may pass a
    superset."""
    text, order = positional_statement(sql)
    return text, [params[n] for n in order]


class _PushedDoneWatch(DoneWatch):
    """A watch on a store that pushes: `fired` is set by a notification for the
    task that arrives while nobody is waiting on it."""

    def __init__(self, store: PostgresStore, task_id: str) -> None:
        super().__init__(store, task_id)
        self._pg = store
        self.fired = False

    async def wait(self, timeout_ms: int) -> None:
        # Without a live listener nothing was pushed, so there is nothing to
        # skip the sleep for.
        if not self.fired or not self._pg._listener_ready():
            await self._store.task_done_wake(self._task_id, timeout_ms)
        # Whatever arrived up to here is covered by the read that follows.
        self.fired = False

    def close(self) -> None:
        self._pg._drop_done_watch(self)

    @property
    def live(self) -> bool:
        # Asking also restarts a dropped listener, so a long wait that went back
        # to the tighter schedule returns to this one when the push does.
        return self._pg._listener_ready() and self._pg._push_proven


class PostgresStore(TaskStore):
    def __init__(
        self,
        source: str | PgExecutor,
        *,
        min_size: int = 1,
        max_size: int = 10,
        schema: str | None = None,
    ):
        """`source` is either a libpq connection string — this store then owns an
        asyncpg pool and requires the optional asyncpg package — or a PgExecutor
        the caller already has, which this store uses and never closes."""
        if schema is not None:
            check_schema_name(schema)
        self._dsn = source if isinstance(source, str) else None
        # The caller's executor, if one was injected — never closed by this store.
        self._provided: PgExecutor | None = None if isinstance(source, str) else source
        # Set once migrations have run and the protocol version checked out.
        self._executor: PgExecutor | None = None
        self._min_size = min_size
        self._max_size = max_size
        self._schema = schema
        self._init_lock = asyncio.Lock()
        self._sql = load_statements("postgres")
        # LISTEN/NOTIFY state. One dedicated connection listens on the trigger's
        # two channels and the probe's
        # (see 0003_notify.sql and the claim_wake/task_done_wake contract on
        # TaskStore). Failure to establish or keep it silently degrades the
        # store to the base class's plain polling.
        self._listener: Any = None
        self._listener_connecting: asyncio.Task | None = None
        #: The proof of the current listener while its query is out.
        self._proving: asyncio.Task | None = None
        # Whether the current listener has shown that it delivers — see
        # _prove_push. A subscription that was accepted is not one that
        # works: a pooler in transaction mode takes the LISTEN and hands the
        # notifications to nobody. Wakes do not wait for this (a wake that
        # never comes costs one poll), but `wait` trusts a live push with a
        # ten times longer nap, and that it does only on proof.
        self._push_proven = False
        # The payload the proof in flight is waiting to hear back.
        self._push_probe: str | None = None
        # LISTEN is off for good: the store was closed, or the server accepted
        # a connection but refused LISTEN (e.g. a transaction-mode pooler) —
        # deterministic, so retrying would fail the same way every time.
        # A failure to even connect is transient (network blip, server
        # restarting): retry, but not before this loop-clock time, backing off
        # so a down server is not hammered from the poll loop. These three are
        # re-armed together by _reset_listener_state().
        self._reset_listener_state()
        # Bumped by close(). A connect() that started before the bump must not
        # publish what it built: close() does not take the init lock, so an
        # in-flight connect outlives it and would otherwise install an executor —
        # and, worse, a LISTEN connection — on a store nobody will close again.
        self._generation = 0
        # Queues notified while nobody was waiting; consumed by the next
        # claim_wake so a wake that lands between polls is not lost. The event
        # broadcasts "some queue was notified"; waiters filter for themselves.
        self._pending_queues: set[str] = set()
        # The queues some caller has actually waited on — the only ones worth
        # buffering into _pending_queues.
        #
        # Without it that buffer is a leak: every cairnq_queued notification
        # lands in it, and only claim_wake consumes, and only the queues it
        # names. A client-side handle never calls claim_wake at all, and a worker
        # only ever names its own queues — so a deployment whose queue names
        # carry an identity ("user:1234") grows the set forever. This one is
        # bounded by what this process claims from, which is its own config.
        #
        # Registered from claim_session as well as from claim_wake, so a
        # worker's queues are known from its first claim rather than from its
        # first empty poll: a notification landing between those two would
        # otherwise be dropped, costing a poll interval exactly when work has
        # just arrived.
        #
        # The bound holds because a worker's queue list is its configuration. A
        # caller driving claim_wake/claim with per-tenant queue names directly
        # still accumulates one entry per distinct name it passes.
        self._wakeable_queues: set[str] = set()
        self._queued_event = asyncio.Event()
        self._done_waiters: dict[str, set[asyncio.Event]] = {}
        # Open watches per task id — see task_done_watch.
        self._done_watches: dict[str, set[_PushedDoneWatch]] = {}

    # ------------------------------------------------------------------ setup
    async def connect(self) -> None:
        if self._executor is not None:
            return
        # The lock makes concurrent first-touch operations share one executor
        # instead of each racing to create its own (double-check after acquiring).
        async with self._init_lock:
            if self._executor is not None:
                return
            generation = self._generation
            executor = self._provided or await create_pool_executor(
                self._dsn or "",
                min_size=self._min_size,
                max_size=self._max_size,
                schema=self._schema,
            )
            try:
                # Before migrations, which would otherwise create the very
                # installation this is trying to warn about.
                await self._check_schema(executor)
                await self._apply_migrations(executor)
                check_protocol_version(await self._read_protocol_version(executor))
                # Before publishing the executor, so no row is ever mapped
                # against an unmeasured wire form.
                self._json_is_text = await self._detect_json_wire_form(executor)
            except BaseException:
                # Never leak an executor we created; never close one we were handed.
                if self._provided is None:
                    with contextlib.suppress(Exception):
                        await executor.close()
                raise
            # Closed while we were connecting: this executor has no owner, so
            # drop it rather than publishing it. Nothing below may run — clearing
            # _listener_unavailable here is exactly how a closed store would end
            # up with a listener holding a connection forever.
            if generation != self._generation:
                if self._provided is None:
                    with contextlib.suppress(Exception):
                        await executor.close()
                raise RuntimeError("store was closed while connecting")
            # Publish only a fully-migrated, version-checked executor.
            self._executor = executor
            self._reset_listener_state()
            # Warm the LISTEN connection in the background so the first idle
            # sleep is already wakeable. Fire-and-forget: failure means polling.
            self._listener_ready()
        # Outside the init lock, and after the version check: retention is a
        # background writer, so it must not start against a store this SDK is
        # about to refuse to speak to.
        self._start_retention()

    async def _check_schema(self, session: PgSession) -> None:
        """Refuse a connection pointed somewhere other than the deployment's
        cairnq. The TypeScript SDK applies the same rule; see installations.sql
        for why looking outside the connection's own search_path is the only way
        to see this.

        Two shapes, because ``schema`` means "the schema cairnq's tables live in"
        and cairnq can either arrange that or only check it:

        - ``schema`` given -> assert the connection actually resolves there.
        - ``schema`` omitted -> the dangerous case is being about to create a
          SECOND installation while one already exists elsewhere in this
          database, which is exactly what a mismatched pair of SDKs does.
          Joining an existing installation is fine no matter what else is
          around, so this fires only when this schema has no cairnq and some
          other schema does.

        That narrowness is what keeps it from crying wolf. Two applications each
        running their own cairnq in their own schema are legitimate; the second
        one to be set up trips this once, and naming ``schema`` explicitly —
        which such a deployment should be doing anyway — is both the fix and the
        confirmation.
        """
        # One row per installation; the statement's LEFT JOIN guarantees at
        # least one, so current_schema is readable even where cairnq lives
        # nowhere yet.
        rows = [dict(r) for r in await session.query(self._sql["installations"], [])]
        current = rows[0].get("current_schema") if rows else None
        installations = [r["schema"] for r in rows if r.get("schema") is not None]

        if self._schema is not None:
            if current != self._schema:
                raise SchemaMismatch(
                    f"cairnq is configured for schema {self._schema!r} but this "
                    f"connection resolves to {current!r} — check the connection's "
                    "search_path"
                )
            return
        # A search_path naming nothing that exists: there is no "here" to compare
        # against, and the migrations are about to fail with a clearer message.
        if current is None:
            return
        if not installations or current in installations:
            return

        found = ", ".join(repr(s) for s in installations)
        raise SchemaMismatch(
            f"cairnq tables already exist in schema {found} of this database, but "
            f"this connection resolves to {current!r}, where there are none. "
            "Connecting would create a second, parallel installation that the "
            "other one can never see — an API and a worker split this way agree "
            "about everything except where, and no task crosses. Point this "
            "process at the same schema (schema=..., or options=-c "
            "search_path=... in the DSN), or pass schema= explicitly to confirm "
            "a separate installation is what you meant."
        )

    async def _apply_migrations(self, executor: PgExecutor) -> None:
        # Under the cold-start lock: `create table if not exists` is not safe to
        # race, and processes starting together on an empty database do race it
        # — the loser fails on the catalog's unique index and its connect()
        # raises. The table lock below cannot cover this; it is a lock on this
        # very table.
        async with executor.transaction() as session:
            await session.execute(self._sql["lock_migrations"])
            await session.execute(
                "create table if not exists cairnq_migrations "
                "(name text primary key, applied_at_ms bigint not null)"
            )
        for name, sql in load_migrations("postgres"):
            # Check and apply inside one transaction, with the table lock taken
            # up front: two processes cold-starting together would otherwise both
            # see a migration as unapplied and both run it.
            async with executor.transaction() as session:
                await session.execute("lock table cairnq_migrations in exclusive mode")
                already = await session.query(
                    "select 1 from cairnq_migrations where name = $1", [name]
                )
                if not already:
                    await session.execute(sql)  # multi-statement DDL
                    await session.query(
                        "insert into cairnq_migrations (name, applied_at_ms) values "
                        "($1, (extract(epoch from now()) * 1000)::bigint)",
                        [name],
                    )

    def _reset_listener_state(self) -> None:
        """A fresh connection gets a fresh verdict on LISTEN.

        Every path here connects lazily, so a store used again after close simply
        reconnects — and without this it would reconnect permanently degraded to
        polling, having decided "no push channel" about a connection that no
        longer exists. Called from __init__ for the initial state and from
        connect() for every later one, so the three fields cannot be re-armed by
        halves. Only ever safe under connect()'s generation check."""
        self._listener_unavailable = False
        self._listener_retry_at = 0.0
        self._listener_backoff_ms = LISTENER_RETRY_MS

    async def close(self) -> None:
        self._generation += 1  # disown any connect still in flight
        self._listener_unavailable = True  # no revival after close
        stop, self._listener = self._listener, None
        self._push_proven = False
        self._push_probe = None
        if stop is not None:
            with contextlib.suppress(Exception):
                stop()
        if self._listener_connecting is not None:
            self._listener_connecting.cancel()
            with contextlib.suppress(BaseException):
                await self._listener_connecting
        proving, self._proving = self._proving, None
        if proving is not None:
            proving.cancel()
            with contextlib.suppress(BaseException):
                await proving
        self._release_waiters()
        executor, self._executor = self._executor, None
        # An injected executor belongs to the caller, whose other work would not
        # survive cairnq closing it.
        if executor is not None and self._provided is None:
            await executor.close()

    # ----------------------------------------------------------- wake channel
    def _register_wakeable(self, queues: list[str]) -> None:
        self._wakeable_queues.update(queues)

    async def claim_wake(self, queues: list[str], timeout_ms: int) -> None:
        self._register_wakeable(queues)
        if not self._listener_ready():
            await super().claim_wake(queues, timeout_ms)
            return
        deadline = asyncio.get_running_loop().time() + timeout_ms / 1000
        while True:
            # Consume every pending notification for our queues; any hit wakes.
            hit = self._pending_queues.intersection(queues)
            if hit:
                self._pending_queues.difference_update(queues)
                return
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return
            # Broadcast wake: another queue's notification loops us back to
            # waiting with the remaining budget instead of waking the worker.
            self._queued_event.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._queued_event.wait(), remaining)

    async def task_done_wake(self, task_id: str, timeout_ms: int) -> None:
        if not self._listener_ready():
            await super().task_done_wake(task_id, timeout_ms)
            return
        event = asyncio.Event()
        waiters = self._done_waiters.setdefault(task_id, set())
        waiters.add(event)
        try:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(event.wait(), timeout_ms / 1000)
        finally:
            waiters.discard(event)
            if not waiters:
                self._done_waiters.pop(task_id, None)

    def task_done_watch(self, task_id: str) -> DoneWatch:
        """`task_done_wake` only hears a notification that lands while it is
        waiting, and a wait loop spends part of every beat not waiting: it is
        reading the status. A task that finished during that round trip notified
        nobody, and the loop then slept its whole interval on a task that was
        already done — up to `max_poll_ms`, which callers raise precisely because
        they trust the push. The watch is registered before the first read and
        remembers a notification that arrives between waits, so the next `wait`
        returns at once and the re-read sees the result."""
        self._listener_ready()  # start LISTEN now rather than at the first wait
        watch = _PushedDoneWatch(self, task_id)
        self._done_watches.setdefault(task_id, set()).add(watch)
        return watch

    def _drop_done_watch(self, watch: _PushedDoneWatch) -> None:
        watches = self._done_watches.get(watch._task_id)
        if watches is not None:
            watches.discard(watch)
            if not watches:
                self._done_watches.pop(watch._task_id, None)

    def _listener_ready(self) -> bool:
        """True once the LISTEN connection is up; starts connecting it
        otherwise (respecting the transient-failure backoff). Callers fall back
        to plain polling until it is ready (or forever, if it can't be
        established) — correctness never depends on it."""
        if self._listener is not None:
            return True
        if (
            not self._listener_unavailable
            and self._listener_connecting is None
            and asyncio.get_running_loop().time() >= self._listener_retry_at
        ):
            self._listener_connecting = asyncio.get_running_loop().create_task(
                self._start_listener()
            )
        return False

    async def _start_listener(self) -> None:
        try:
            executor = self._executor or self._provided
            # Not connected yet: transient by definition — connect() calls back in.
            if executor is None:
                return
            if getattr(executor, "listen", None) is None:
                self._listener_unavailable = True  # this executor will never push
                return
            try:
                stop = await executor.listen(
                    (QUEUED_CHANNEL, DONE_CHANNEL, PROBE_CHANNEL),
                    self._on_notification,
                    # A dropped listener degrades to polling; the next wake
                    # reconnects.
                    self._on_listener_lost,
                )
            except ListenUnavailable:
                # Deterministic (e.g. a transaction-mode pooler): off for good
                # rather than a reconnect loop that cannot succeed.
                self._listener_unavailable = True
                return
            except Exception:
                # Could not establish it — transient. Schedule a backed-off
                # retry; polling covers the gap.
                self._listener_retry_at = (
                    asyncio.get_running_loop().time() + self._listener_backoff_ms / 1000
                )
                self._listener_backoff_ms = min(
                    LISTENER_RETRY_MAX_MS, self._listener_backoff_ms * 2
                )
                return
            if self._listener_unavailable:
                with contextlib.suppress(Exception):
                    stop()  # closed while we were subscribing
                return
            self._listener = stop
            self._listener_backoff_ms = LISTENER_RETRY_MS
            # A task that finished while the subscription was still coming
            # up notified nobody. A watch opened in that time would otherwise
            # sleep its first whole interval on a push that has already gone
            # by, so each is marked: its next wait returns at once and the
            # status is read again.
            for watches in self._done_watches.values():
                for watch in watches:
                    watch.fired = True
            # A task of its own: the proof is a query on the pool, which
            # may be a long time coming, and a listener that drops meanwhile
            # reconnects only once this start-up has returned.
            if self._proving is not None:
                self._proving.cancel()
            self._proving = asyncio.get_running_loop().create_task(
                self._prove_push(executor)
            )
        finally:
            self._listener_connecting = None

    async def _prove_push(self, executor: PgExecutor) -> None:
        """Have the new listener show that it delivers: send a notification
        through the executor — another connection — and count the push as
        proven once the listener hands that payload back. Sent from the
        listener's own connection it would prove nothing, since a pooler
        returns a session's own notifications along with the reply.

        There is no timeout to tune. A proof that never arrives leaves the
        push unproven for the life of this listener, and `wait` on the
        schedule it has without a push. Other stores on the channel hear a
        payload that is not the one they sent and ignore it."""
        probe = f"probe:{uuid.uuid4()}"
        self._push_proven = False
        self._push_probe = probe
        # Unproven is the safe side: the tighter schedule stays.
        with contextlib.suppress(Exception):
            await executor.query("select pg_notify($1, $2)", [PROBE_CHANNEL, probe])

    def _on_notification(self, channel: str, payload: str | None) -> None:
        if channel == PROBE_CHANNEL:
            # Only the proof this listener is waiting for counts: another
            # store's, or one sent to a listener this store has since
            # replaced, does not.
            if payload and payload == self._push_probe:
                self._push_probe = None
                self._push_proven = self._listener is not None
            return
        if channel == QUEUED_CHANNEL and payload:
            # Buffered only for a queue someone waits on — see _wakeable_queues.
            if payload in self._wakeable_queues:
                self._pending_queues.add(payload)
            self._queued_event.set()
        elif channel == DONE_CHANNEL and payload:
            for event in self._done_waiters.get(payload, ()):
                event.set()
            for watch in self._done_watches.get(payload, ()):
                watch.fired = True

    def _on_listener_lost(self) -> None:
        # A dropped listener degrades to polling; the next wake call reconnects.
        self._listener = None
        self._push_proven = False
        self._push_probe = None
        # Whatever finishes while nothing is listening notifies nobody. A watch
        # may find the listener reconnected by its next wait and trust it with a
        # long nap, so each one is marked: that wait returns at once and the
        # task is read again.
        for watches in self._done_watches.values():
            for watch in watches:
                watch.fired = True
        self._release_waiters()

    def _release_waiters(self) -> None:
        # Release everyone promptly; their fallback poll takes over.
        self._queued_event.set()
        for waiters in list(self._done_waiters.values()):
            for event in waiters:
                event.set()

    async def _detect_json_wire_form(self, session: PgSession) -> bool:
        """Whether this driver hands json/jsonb back as text, measured rather
        than assumed.

        asyncpg returns json/jsonb as ``str`` by default, but a caller may have
        registered a decoding codec, and an injected executor may be over an
        entirely different driver. The two forms are indistinguishable from a
        value once it arrives (see Task.from_row), so the answer has to come from
        the driver itself.

        A JSON string is the probe because it is the only value whose two forms
        differ: as text it arrives with its quotes (``'"cairnq"'``, 8 characters),
        as a decoded value without them (``'cairnq'``, 6). One statement, once per
        connect."""
        rows = await session.query("""select '"cairnq"'::jsonb as probe""", [])
        return bool(rows) and dict(rows[0])["probe"] == '"cairnq"'

    async def _read_protocol_version(self, session: PgSession) -> int:
        # Takes an explicit session: during connect the executor is not published
        # yet, so this cannot go through _fetch. The statement binds nothing.
        rows = await session.query(self._sql["protocol_version"], [])
        return int(dict(rows[0])["value"]) if rows else 0

    async def protocol_version(self) -> int:
        await self._ensure()
        assert self._executor is not None
        return await self._read_protocol_version(self._executor)

    async def _ensure(self) -> None:
        if self._executor is None:
            await self.connect()

    # ----------------------------------------------------------- dialect seam
    async def _fetch(self, name: str, params: dict[str, Any]) -> list[Any]:
        await self._ensure()
        assert self._executor is not None
        text, values = to_positional(specialize(self._sql[name], params), params)
        return await self._executor.query(text, values)

    def _bound_fetch(self, session: PgSession) -> Fetch:
        """A Fetch that runs the protocol's statements on one particular session."""

        async def fetch(name: str, params: dict[str, Any]) -> list[Any]:
            text, values = to_positional(specialize(self._sql[name], params), params)
            return await session.query(text, values)

        return fetch

    @contextlib.asynccontextmanager
    async def _transaction(self) -> AsyncIterator[Fetch]:
        await self._ensure()
        assert self._executor is not None
        async with self._executor.transaction() as session:
            yield self._bound_fetch(session)

    @contextlib.asynccontextmanager
    async def _transaction_with_session(self) -> AsyncIterator[tuple[Fetch, Any]]:
        await self._ensure()
        assert self._executor is not None
        async with self._executor.transaction() as session:
            yield self._bound_fetch(session), session

