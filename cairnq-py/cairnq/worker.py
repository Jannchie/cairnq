from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import signal
from collections import defaultdict
from collections.abc import Awaitable
from dataclasses import dataclass
from types import FrameType
from typing import Any, Callable, Literal

from ._backoff import (
    DEFAULT_RETRY_BACKOFF_MAX_MS,
    DEFAULT_RETRY_BACKOFF_MS,
    fail_delay_ms,
    retry_delay_ms,
)
from ._ids import new_id
from ._presence import DEFAULT_PRESENCE_INTERVAL_MS, start_presence
from .backpressure import DEFAULT_MAX_WAIT_MS, QueueDepthLimit
from .context import TaskContext
from .errors import (
    LostLease,
    SerializationError,
    as_envelope,
    error_envelope,
)
from .models import Task, TaskDef, task_name
from .store.base import TaskStore
from .store.pg_executor import PgExecutor
from .store.postgres import PostgresStore
from .store.sqlite import SQLiteStore
from .sync_context import SyncTaskContext

Handler = Callable[..., Any]
# Where an error the worker recovered from came from.
ErrorPhase = Literal["claim", "execute", "presence"]
OnError = Callable[[BaseException, dict[str, Any]], None]

# retry_delay_ms and the two backoff defaults are imported above rather than
# defined here: they moved to _backoff so TaskContext.fail could share them
# without context.py importing the module that imports it. They stay importable
# from this module, which is where they used to live.

# Wait after a failed claim, so a broken database is not polled in a tight loop.
CLAIM_ERROR_BACKOFF_S = 0.25


_log = logging.getLogger("cairnq")


class _AttemptTimeout(Exception):
    """Internal: an attempt outran max_run_ms and was abandoned."""


class _HandlerCancelled(Exception):
    """Internal: the handler ended in a CancelledError nobody sent it.

    A handler that awaits something which gets cancelled — a child task, a
    future, an anyio cancel scope leaking out — raises CancelledError without
    the worker having cancelled anything. That is a BaseException, so it used to
    pass every `except Exception` on the way out and leave the task `running`
    with nothing recorded, to be redelivered only when its lease expired. It is
    a handler failure like any other and is recorded as one."""


def _cancelled_envelope(name: str) -> dict[str, Any]:
    return error_envelope(
        type="CancelledError",
        code="handler_error",
        message=f"handler for {name!r} raised CancelledError: something it awaited "
        "was cancelled",
        retryable=True,
    )


def _check_on_error(on_error: Any) -> None:
    """Refuse an `on_error` that cannot be called as `on_error(exc, info)`.

    The hook is called from inside a guard that swallows whatever it raises — a
    reporting hook must not take the worker down — so a hook with the wrong
    arity fails on every call and reports nothing, ever: the one place an
    operator would learn the worker is limping stays empty. `Retention.on_error`
    takes one argument, which is what makes a one-argument lambda an easy
    mistake here. The signature is static, so say so once, at construction."""
    if not callable(on_error):
        raise TypeError(f"on_error must be callable, got {type(on_error).__name__}")
    try:
        signature = inspect.signature(on_error)
    except (TypeError, ValueError):
        return  # a builtin or C callable: nothing to inspect, so nothing to refuse
    try:
        signature.bind(None, {})
    except TypeError:
        raise TypeError(
            "on_error is called as on_error(exc, info) — info being a dict with "
            f"'phase' and, for a task, 'task_id' — but {on_error!r} has the "
            f"signature {signature}"
        ) from None


def _timeout_envelope(name: str, max_run_ms: int) -> dict[str, Any]:
    return error_envelope(
        type="HandlerTimeout",
        code="handler_timeout",
        message=f"handler for {name!r} exceeded max_run_ms={max_run_ms}ms; "
        "the attempt was abandoned",
        retryable=True,
    )


def _consume_result(task: asyncio.Task) -> None:
    """Retrieve an abandoned attempt's outcome so asyncio never logs it as an
    unretrieved exception. The outcome itself is discarded — the task was
    already failed as handler_timeout."""
    if not task.cancelled():
        task.exception()


def _wants_payload(handler: Handler) -> bool:
    """Whether a handler declares a parameter to receive the payload — a second
    positional arg, or *args. Decided once from the static signature at
    registration time, never re-derived per task run."""
    P = inspect.Parameter
    params = list(inspect.signature(handler).parameters.values())
    positional = [p for p in params if p.kind in (P.POSITIONAL_ONLY, P.POSITIONAL_OR_KEYWORD)]
    has_var_positional = any(p.kind is P.VAR_POSITIONAL for p in params)
    # ctx fills the first positional slot; payload fills the second if present.
    return len(positional) >= 2 or has_var_positional


def _required_name(fn: Handler) -> str:
    """Task name derived from a handler registered without an explicit one. Rejects
    a name that can't serve as a task name (e.g. a lambda's '<lambda>'), mirroring
    the TS SDK's guard against anonymous handlers."""
    name = getattr(fn, "__name__", "")
    if not name.isidentifier():
        raise ValueError(
            f"worker.task: cannot derive a task name from {name or fn!r}; pass one "
            "explicitly, e.g. @worker.task('summary.create')"
        )
    return name


def _is_async_handler(fn: Handler) -> bool:
    """Whether calling `fn` hands back a coroutine to await, rather than doing the
    work on the caller's thread. Decided once at registration, since the answer is
    static and the hot path must not re-derive it."""
    if inspect.iscoroutinefunction(fn):
        return True
    # A callable object is a handler too, and its asyncness lives on __call__.
    call = getattr(type(fn), "__call__", None)
    return call is not None and inspect.iscoroutinefunction(call)


async def _call(handler: Handler, is_async: bool, *args: Any) -> Any:
    """Call a handler — the one place that decides sync handlers are as welcome
    as async ones.

    **A sync handler runs on a worker thread, never on the event loop.** The loop
    is what renews this task's lease, and a handler that occupies it for seconds
    at a time — a GPU forward, a hash over a large file, a synchronous HTTP
    client — starves the heartbeat until the lease expires and another worker
    picks the task up while this one is still computing it. That failure is
    invisible from inside the handler, so it is not left to the caller to avoid.
    The threads come from asyncio's default executor, which bounds how many sync
    handlers run at once independently of `concurrency`.

    Two consequences worth knowing. A sync handler cannot await, so the context
    it is handed is a `SyncTaskContext`: the same members, with methods that block
    the handler's thread while the loop runs them. And a thread
    cannot be cancelled, so `max_run_ms` stops *waiting* for a sync handler
    without stopping the handler — the attempt is abandoned and the thread runs to
    completion.

    The argument list is the calling convention, and there are three: a
    single-task handler receives `(ctx, payload)` (the whole payload dict —
    destructure it yourself), or `(ctx)` alone when it declares no payload
    parameter, and a batch handler receives one argument, the list of contexts.
    There is no payload shortcut to pair with the batch form: payloads are per
    task, so they are read off the items (`item.payload`), which is also what a
    handler must hold to settle one of them."""
    if is_async:
        return await handler(*args)
    result = await asyncio.to_thread(handler, *args)
    # A sync function may still hand back an awaitable (a partial around a
    # coroutine function, a callable returning one); await it here, on the loop.
    return await result if inspect.isawaitable(result) else result


class _HandlerWatch:
    """A registration whose handler reports when its own code has ended, as
    opposed to when the worker stopped waiting for it.

    The two differ after `max_run_ms`: the attempt is abandoned and the call
    returns, while a sync handler's thread runs on (a thread cannot be
    cancelled) and an async handler may still be unwinding. `when_ended` runs
    its callback once the handler has really returned — immediately, if it
    already has, or if it was never entered at all. (A sync handler whose
    thread is picked up in the instant after the call gave up on it slips
    through as "never entered"; that takes a saturated executor and a
    `max_run_ms` shorter than its queue.)"""

    def __init__(self, reg: "_Registration") -> None:
        self._loop = asyncio.get_running_loop()
        self._entered = False
        self._ended = False
        self._waiting: list[Callable[[], None]] = []
        # A sync handler that returned an awaitable: the rest of it, which
        # `_call` awaits on the loop, and whether that has begun.
        self._rest: list[Any] = []
        self._rest_begun = False
        self._call_over = False
        fn = reg.fn

        if reg.is_async:

            async def watched(*args: Any) -> Any:
                self._entered = True
                try:
                    return await fn(*args)
                finally:
                    self._finish()

        else:

            def watched(*args: Any) -> Any:
                # On a worker thread: the flag is a plain write, and the finish
                # is posted to the loop, which owns everything it touches.
                self._entered = True
                try:
                    result = fn(*args)
                except BaseException:
                    self._post(self._finish)
                    raise
                if not inspect.isawaitable(result):
                    self._post(self._finish)
                    return result
                # Not over yet: a sync callable may hand back an awaitable (a
                # decorator written as a plain function around an async
                # handler), and `_call` awaits that on the loop. The handler
                # has ended when *that* has. Posted before this returns, so
                # the loop knows of the rest before `_call` can reach it.
                rest = self._awaited(result)
                self._rest = [rest, result]
                self._post(self._rest_returned)
                return rest

        self.reg = _Registration(watched, reg.wants_payload, reg.is_async, reg.batch, reg.resource)

    def _post(self, callback: Callable[[], None]) -> None:
        with contextlib.suppress(RuntimeError):  # loop already closed
            self._loop.call_soon_threadsafe(callback)

    async def _awaited(self, rest: Awaitable[Any]) -> Any:
        self._rest_begun = True
        try:
            return await rest
        finally:
            self._finish()

    def _rest_returned(self) -> None:
        # The thread came back with more to run. If the call was abandoned
        # while it was out, nothing is left to await that: it never runs.
        if self._call_over:
            self._drop_rest()

    def _drop_rest(self) -> None:
        for pending in self._rest:
            close = getattr(pending, "close", None)
            if close is not None:
                close()  # never started, so this only spares the warning
        self._finish()

    def _finish(self) -> None:
        self._ended = True
        waiting, self._waiting = self._waiting, []
        for callback in waiting:
            callback()

    def when_ended(self, callback: Callable[[], None]) -> None:
        """Called once the call is over, which is what makes an awaitable the
        thread returned but nobody began awaiting one that never will be."""
        self._call_over = True
        if self._ended or not self._entered:
            callback()
            return
        self._waiting.append(callback)
        if self._rest and not self._rest_begun:
            self._drop_rest()


@dataclass(frozen=True)
class _Registration:
    """What `worker.task` recorded for one task name."""

    fn: Handler
    #: Whether a single-task handler declared a payload parameter, decided once
    #: from the signature so the hot path never re-inspects it.
    wants_payload: bool
    #: Whether the handler is a coroutine function. A sync one is dispatched to a
    #: thread instead of running on the loop — see `_call`.
    is_async: bool
    #: Tasks per handler call, or None for one-at-a-time delivery.
    batch: int | None = None
    #: Resource this name's calls draw from, or None to draw from nothing but
    #: the worker budget. Declared in `Worker(resources=...)`.
    resource: str | None = None


@dataclass(frozen=True)
class _ClaimSource:
    """One draw's worth of quota: a set of names and how many handler calls they
    may start.

    A name that limits itself — by `batch`, or by a `resource` it shares with
    other names — gets a source to itself, because its quota cannot be expressed
    in a draw shared with names that count differently. Everything else shares
    one, where a task is a call."""

    names: tuple[str, ...]
    #: Tasks per call — 1 for the shared source.
    batch: int
    #: Resource this source draws from, or None. The ceiling it names is shared
    #: with the other sources that declare it, which is what keeps two names off
    #: one scarce thing at the same time.
    resource: str | None = None


class _ClaimPlanner:
    """The worker's claim-scheduling state, in one object: which names draw
    together and at what batch size, which shared resource each draw spends, how
    many calls each resource still has room for, and whose turn it is.

    A name that limits itself — by `batch`, or by a `resource` — needs a quota
    the shared draw cannot express, so it gets a source of its own; every other
    name shares one, where a task is a call.

    A resource is deliberately *not* one source spanning its names: `batch` is
    per name, and a single source carries one batch size, so two members that
    batch differently could not share a draw. Keeping a source per name and
    letting several of them draw down one shared ceiling composes with batching
    instead of excluding it.
    """

    def __init__(self, capacities: dict[str, int]):
        self._capacities = capacities
        #: In service order: the source that has gone longest without a draw
        #: comes first — see plan().
        self._sources: tuple[_ClaimSource, ...] = ()
        #: The registrations those sources were built from. A copy, replaced
        #: together with them, so a plan holds one consistent pair — see plan().
        self._regs: dict[str, _Registration] = {}
        #: Calls holding units of each declared resource.
        self._in_flight: dict[str, int] = {}

    def rebuild(self, handlers: dict[str, _Registration]) -> None:
        """Rebuild the sources from the registrations. Called from register(),
        which is the only place the set changes, so a poll never pays for it."""
        sources: list[_ClaimSource] = []
        shared: list[str] = []
        for name, reg in handlers.items():
            if reg.batch is not None or reg.resource is not None:
                sources.append(_ClaimSource((name,), reg.batch or 1, reg.resource))
            else:
                shared.append(name)
        if shared:
            sources.append(_ClaimSource(tuple(shared), 1))
        self._sources = tuple(sources)
        self._regs = dict(handlers)

    @property
    def empty(self) -> bool:
        return not self._sources

    def open_names(self) -> list[str]:
        """The names a claim could take a row for right now: every source's,
        less those waiting on a resource that is at capacity.

        This is what the claim probe is filtered by, so a worker whose only
        queued work is behind a full resource reads "nothing to claim" from one
        statement instead of opening a transaction to draw zero rows from it.
        Empty when every source is waiting — the probe then answers for expired
        leases alone, which keeps recovery on its poll cadence however long the
        resource stays held."""
        return [
            name
            for src in self._sources
            if self._headroom(src, {}) != 0
            for name in src.names
        ]

    async def plan(
        self,
        free: int,
        claim: Callable[[list[str] | None, int], Awaitable[list[Task]]],
        heads: Callable[[list[str]], Awaitable[dict[str, int]]],
        split: Callable[
            [list[Task], "dict[str, _Registration]"],
            list[tuple["_Registration | None", list[Task]]],
        ],
    ) -> list[tuple[_ClaimSource, list[tuple["_Registration | None", list[Task]]]]]:
        """Draw up to `free` handler calls from one claim transaction.

        The source whose first due task has the highest priority draws first, so
        priority means the same thing across names that draw separately as it
        does inside one draw: a `query` at priority 10 is not made to take turns
        with a backlog of `ingest` at 0 for the GPU they share. `heads` is the
        one read that answers it, asked only when more than one source could
        draw — with a single source there is no order to decide — and a source
        it reports nothing due for is skipped rather than drawn empty.

        While sources compete, a draw is **one call**, and the head of the
        source that drew is read again before the next: a draw that took
        everything it had room for would carry the tasks behind its head
        along with it, and a `query` at 10 followed by a backlog at 0 would
        take both GPU units from an `ingest` at 5. The last source left with
        anything due has nobody to be compared with and takes the rest of
        the budget in one draw.

        Among sources at the same priority, least-recently-served goes first —
        in a fixed order the first source would take every free slot and the
        rest would starve behind its backlog. A source moves to the back only when a draw actually gave it
        rows: one that was passed over, because its resource was full or nothing
        of its was queued, keeps its place and is first in line when that
        changes. Turning the order on every poll instead — which this used to do
        — lets the polls that draw nothing decide whose turn it is, and with two
        names on a capacity-1 resource they decide the same way every time: one
        name is served until its backlog is gone and the other never runs.

        Each draw sizes itself from what the previous ones took, so a source with
        nothing queued costs nothing; that feedback is why this runs inside the
        claim transaction rather than dividing the budget up front. It must await
        nothing but `claim` and `heads` — the store holds the write lock while
        it runs.

        `split` is the worker's `_deliveries`: rows become handler calls there, so
        spending the budget against its result is the only way the two cannot
        disagree. It is handed the registrations this plan began with: a draw is
        sized by its source's batch and charged to its source's resource, and
        rows split by a registration made since would be neither — a batch of
        four re-registered without one becomes four calls on a resource that
        had room for one."""
        # The sources as they stood when this plan began. A handler registered
        # while a claim below is in flight replaces them (see rebuild), and
        # turning the order of the old ones into the new tuple would put a
        # source back that no longer exists — its names drawn twice per poll,
        # and without the resource they have since been given.
        sources = self._sources
        regs = self._regs
        open_ = [src for src in sources if self._headroom(src, {}) != 0]
        # One entry per draw, in the order they were made — which is the
        # order the calls start in, so a source drawn twice does not have
        # its second call start ahead of what was drawn between the two.
        drawn: list[tuple[_ClaimSource, list[tuple[_Registration | None, list[Task]]]]] = []
        # The sources that drew, least recently served first: a source drawn
        # again moves to the back again. Kept by first service instead, two
        # sources sharing three slots would go A, B, A on every poll and
        # leave A at the front each time — two calls in three, for as long
        # as both have work.
        served: list[_ClaimSource] = []
        left = free
        # Resource units this poll has already drawn. `_in_flight` only moves
        # when a call is dispatched, which happens after this whole plan returns
        # — so without a local tally two sources sharing a resource would each
        # see its full ceiling and together overshoot it.
        taken: dict[str, int] = {}

        def quota_of(src: _ClaimSource) -> int:
            own = self._headroom(src, taken)
            return left if own is None else min(own, left)

        async def draw(src: _ClaimSource, quota: int) -> bool:
            nonlocal left
            rows = await claim(list(src.names), src.batch * quota)
            if not rows:
                return False
            calls = split(rows, regs)
            drawn.append((src, calls))
            if src in served:
                served.remove(src)
            served.append(src)
            left -= len(calls)
            if src.resource is not None:
                taken[src.resource] = taken.get(src.resource, 0) + len(calls)
            return True

        if len(open_) == 1:
            await draw(open_[0], quota_of(open_[0]))
        elif len(open_) > 1:
            # The priority of each source's first due row; absent when it has none.
            top: dict[_ClaimSource, int] = {}

            async def read(sources: list[_ClaimSource]) -> None:
                head = await heads([name for src in sources for name in src.names])
                for src in sources:
                    best = max((head[n] for n in src.names if n in head), default=None)
                    if best is None:
                        top.pop(src, None)
                    else:
                        top[src] = best

            await read(open_)
            # Least recently served first, and kept that way: a source that
            # draws goes to the back, so sources at one priority take turns
            # here too.
            line = [src for src in open_ if src in top]
            while left > 0:
                nxt: _ClaimSource | None = None
                for src in line:
                    if quota_of(src) <= 0:
                        continue
                    if nxt is None or top[src] > top[nxt]:
                        nxt = src
                if nxt is None:
                    break
                src = nxt
                line = [other for other in line if other is not src]
                contested = any(quota_of(other) > 0 for other in line)
                # Nothing came back: another worker took its rows since the read.
                if not await draw(src, 1 if contested else quota_of(src)):
                    continue
                if left <= 0 or not contested:
                    continue
                await read([src])
                if src in top:
                    line.append(src)
        if served and self._sources is sources:
            self._sources = (
                tuple(s for s in self._sources if s not in served) + tuple(served)
            )
        return drawn

    def _headroom(self, src: _ClaimSource, taken: dict[str, int]) -> int | None:
        """A source's own call ceiling for one poll, or None when only the
        worker-wide budget applies: its resource's capacity less what is running
        and what earlier draws in this same poll already took."""
        if src.resource is None:
            return None
        return max(
            0,
            self._capacities[src.resource]
            - self._in_flight.get(src.resource, 0)
            - taken.get(src.resource, 0),
        )

    def acquire(self, resource: str | None) -> None:
        """Charge one dispatched call to its resource, for the span of the call."""
        if resource is None:
            return
        self._in_flight[resource] = self._in_flight.get(resource, 0) + 1

    def release(self, resource: str | None) -> None:
        """Give the unit back. Popping at zero keeps the dict to the resources
        actually in flight, so an idle worker holds no entries at all."""
        if resource is None:
            return
        rest = self._in_flight.get(resource, 1) - 1
        if rest > 0:
            self._in_flight[resource] = rest
        else:
            self._in_flight.pop(resource, None)


class Worker:
    def __init__(
        self,
        store: TaskStore,
        queues: list[str] | tuple[str, ...],
        *,
        concurrency: int = 1,
        lease_ms: int = 30_000,
        poll_interval_ms: int = 500,
        # How often the worker reports itself as running, with the queues it
        # claims from and the names it handles — what CairnQ.list_workers /
        # has_worker read, and what lets a timed-out wait say whether anyone was
        # there to run the task. A report stands for three intervals, so that is
        # also how long a worker that died keeps being listed. 0 turns reporting
        # off: the worker runs tasks all the same and is simply not listed.
        presence_interval_ms: int = DEFAULT_PRESENCE_INTERVAL_MS,
        retry_backoff_ms: int = DEFAULT_RETRY_BACKOFF_MS,
        retry_backoff_max_ms: int = DEFAULT_RETRY_BACKOFF_MAX_MS,
        max_run_ms: int | None = None,
        #: How long `stop()` lets running handlers finish when it is not given a
        #: `grace_ms` of its own — which is how `serve()` stops on SIGINT/SIGTERM
        #: and how `background()` stops on exit. None waits without limit.
        stop_grace_ms: int | None = None,
        resources: dict[str, int] | None = None,
        # Backpressure is accepted here too, not only on CairnQ: a handler
        # spawning children through TaskContext.submit is a producer, and in a
        # worker process there is usually no CairnQ handle to have configured
        # the store.
        max_queue_depth: QueueDepthLimit | None = None,
        max_queue_wait_ms: int = DEFAULT_MAX_WAIT_MS,
        on_error: OnError | None = None,
    ):
        if max_run_ms is not None and max_run_ms <= 0:
            raise ValueError(f"max_run_ms must be > 0, got {max_run_ms}")
        if stop_grace_ms is not None and stop_grace_ms < 0:
            raise ValueError(f"stop_grace_ms must be >= 0, got {stop_grace_ms}")
        for resource, capacity in (resources or {}).items():
            if capacity < 1:
                raise ValueError(
                    f"resources[{resource!r}] must be >= 1, got {capacity}"
                )
        if max_queue_depth is not None:
            store.use_backpressure(max_queue_depth, max_queue_wait_ms=max_queue_wait_ms)
        self._store = store
        self._queues = list(queues)
        self._concurrency = concurrency
        self._lease_ms = lease_ms
        # lease/3 gives two beats of slack; the floor only matters for sub-150ms leases.
        self._hb_interval = max(50, lease_ms // 3)
        self._poll = poll_interval_ms
        if presence_interval_ms < 0:
            raise ValueError(f"presence_interval_ms must be >= 0, got {presence_interval_ms}")
        self._presence_interval_ms = presence_interval_ms
        self._retry_backoff_ms = retry_backoff_ms
        self._retry_backoff_max_ms = retry_backoff_max_ms
        # Wall-clock ceiling for one attempt. The heartbeat renews the lease for
        # as long as a handler runs, so a hung handler would otherwise hold its
        # task `running` (and its concurrency slot) forever — cancel can't help,
        # cooperative checks need a live handler. None disables the ceiling.
        self._max_run_ms = max_run_ms
        # The grace period of a stop: the default, when the one in force ends
        # (loop time), and an event that wakes the drain when a later stop()
        # shortens it.
        self._stop_grace_ms = stop_grace_ms
        self._grace_deadline: float | None = None
        self._grace_changed = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._has_run = False
        self._owns_loop = False
        # The contexts of each call in flight, by the asyncio task running it —
        # what a stop whose grace ran out has to release. The stop takes a
        # call out as it does, so a call that no longer finds itself here has
        # been given back and settles nothing (see `_abandon`).
        self._live: dict[asyncio.Task, list[TaskContext]] = {}
        # Calls dispatched whose coroutine has not taken its first step, so
        # `_live` does not know them yet. A stop whose grace period is
        # already over must give their tasks back too: see `_abandon`.
        self._unstarted: dict[asyncio.Task, list[Task]] = {}
        # Which names draw together, what each draw spends, and whose turn it is.
        # Capacities are the declared resources: ceilings several names may draw
        # from, which is what expresses "these handlers share one GPU" without
        # inventing a queue per resource.
        self._resources = dict(resources or {})
        self._planner = _ClaimPlanner(self._resources)
        # Called for errors the worker survived — a claim that threw, a store
        # write that failed while finalizing a task. Without it these are silent:
        # the run loop carries on either way, so this is the only place an
        # operator learns a worker is limping.
        if on_error is not None:
            _check_on_error(on_error)
        self._on_error = on_error
        # Whether a raising hook has been logged yet — see _report.
        self._hook_failure_logged = False
        # name -> registration; the payload-arity decision and the batch size are
        # settled here at registration so the worker hot path never re-inspects
        # signatures.
        self._handlers: dict[str, _Registration] = {}
        self._worker_id = new_id("worker")
        self._stop = asyncio.Event()
        #: Set when a call gives a resource unit back. Cleared before each claim
        #: and awaited by the idle sleep, so a release that lands *during* the
        #: claim still shortens the sleep that follows it.
        self._freed = asyncio.Event()
        # True only when this worker created its own store (via .sqlite); an
        # injected store may be shared, so serve()/background() must not close it.
        self._owns_store = False

    @classmethod
    def sqlite(
        cls,
        path: str,
        *,
        queues: list[str] | tuple[str, ...] = ("default",),
        concurrency: int = 1,
        lease_ms: int = 30_000,
        busy_timeout_ms: int = 5_000,
        **kwargs: Any,
    ) -> "Worker":
        worker = cls(
            SQLiteStore(path, busy_timeout_ms=busy_timeout_ms),
            queues,
            concurrency=concurrency,
            lease_ms=lease_ms,
            **kwargs,
        )
        worker._owns_store = True
        return worker

    @classmethod
    def postgres(
        cls,
        source: str | PgExecutor,
        *,
        queues: list[str] | tuple[str, ...] = ("default",),
        concurrency: int = 1,
        lease_ms: int = 30_000,
        min_size: int = 1,
        max_size: int = 10,
        schema: str | None = None,
        **kwargs: Any,
    ) -> "Worker":
        """Multi-host backend. `source` is a libpq connection string — which
        requires the optional asyncpg package (install cairnq[postgres]) — or a
        PgExecutor over a driver the application already runs.

        `schema` is the schema cairnq's tables live in — arranged by cairnq on
        the DSN path, only asserted on the executor path — and must match every
        other process in the deployment. See CairnQ.postgres."""
        worker = cls(
            PostgresStore(source, min_size=min_size, max_size=max_size, schema=schema),
            queues,
            concurrency=concurrency,
            lease_ms=lease_ms,
            **kwargs,
        )
        worker._owns_store = True
        return worker

    @property
    def worker_id(self) -> str:
        return self._worker_id

    def task(
        self,
        name: str | TaskDef[Any, Any] | Handler | None = None,
        *,
        batch: int | None = None,
        resource: str | None = None,
    ) -> Any:
        """Register a handler. Usable bare (`@worker.task` — registered under the
        function's name), with an explicit name (`@worker.task("summary.create")`)
        for dotted/namespaced or cross-language matching, or with a TaskDef
        (`@worker.task(my_task)`) so the name is shared with the submit side.

        `batch=N` switches this name to batch delivery: the handler takes one
        argument, a `list[TaskContext]` of up to N tasks, instead of
        `(ctx, payload)`. Use it when the work itself is batched — one embedding
        call over 256 texts rather than 256 calls — and size N by what the
        downstream API wants, not by the queue.

        `resource="gpu"` draws each call from a ceiling declared in
        `Worker(resources={"gpu": 1})` and shared with every other name that
        names it. Use it when several handlers contend for one scarce thing —
        a GPU, an index that tolerates a single writer — and the limit belongs
        to the thing rather than to any one of them. At capacity 1 it is
        mutual exclusion across those names. A name that only needs to cap
        itself declares a resource of its own."""
        if callable(name):  # used bare: @worker.task
            self.register(_required_name(name), name, batch=batch, resource=resource)
            return name

        resolved = None if name is None else task_name(name)

        def decorator(fn: Handler) -> Handler:
            self.register(resolved or _required_name(fn), fn, batch=batch, resource=resource)
            return fn

        return decorator

    def register(
        self,
        name: str,
        fn: Handler,
        *,
        batch: int | None = None,
        resource: str | None = None,
    ) -> None:
        if batch is not None and batch < 1:
            raise ValueError(f"batch must be >= 1, got {batch}")
        # Loudly, at registration: an undeclared resource would otherwise read
        # as an unbounded one, so a typo would silently remove the ceiling the
        # caller asked for — the failure this option exists to prevent.
        if resource is not None and resource not in self._resources:
            known = ", ".join(sorted(self._resources)) or "none"
            raise ValueError(
                f"task {name!r} declares resource {resource!r}, which is not in "
                f"Worker(resources=...); declared: {known}"
            )
        self._handlers[name] = _Registration(
            fn, _wants_payload(fn), _is_async_handler(fn), batch, resource
        )
        self._planner.rebuild(self._handlers)

    def stop(self, *, grace_ms: int | None = None) -> None:
        """Stop claiming, and return from `run()` once the handlers in flight are
        done. Handlers see `ctx.stopping` turn true.

        Without `grace_ms` (and with no `stop_grace_ms` on the worker) that wait
        has no limit. With one, a handler still running when it ends is abandoned
        and its task **released**: back to `queued`, claimable at once, the
        interrupted attempt not counted — so a deploy does not cost a task an
        attempt, or fail one submitted with `max_attempts=1`. The abandoned
        handler is treated as one that hit `max_run_ms`: an async handler is
        cancelled, `ctx.lost_lease` turns true and its writes raise LostLease. A
        sync handler's thread cannot be interrupted and runs to its end, so it
        should watch `ctx.stopping` — its task is released on time, but the
        process itself (`serve()`, `asyncio.run`) exits only once that thread
        returns. `grace_ms=0` releases everything at once, including a task
        claimed by a poll that was still in flight: its handler never starts.

        After release, `run()` and `background()` can leave async cleanup on
        the host loop. `serve()` waits for cleanup before closing its loop,
        up to another `max_run_ms` if configured, otherwise without a limit.

        Calling it again can only shorten the wait, never extend it. A stopped
        worker does not run again."""
        grace = self._stop_grace_ms if grace_ms is None else grace_ms
        if grace is not None and self._loop is not None:
            deadline = self._loop.time() + max(0, grace) / 1000
            if self._grace_deadline is None or deadline < self._grace_deadline:
                self._grace_deadline = deadline
                self._grace_changed.set()
        self._stop.set()

    async def close(self) -> None:
        """Close the underlying store connection. Call after run() returns for a
        clean shutdown (otherwise the aiosqlite background thread may outlive the
        event loop)."""
        await self._store.close()

    async def _close_if_owned(self) -> None:
        # serve()/background() only close a store the worker created itself (via
        # Worker.sqlite). An injected store may be shared with a CairnQ client, so
        # closing it here would pull the connection out from under it.
        if self._owns_store:
            with contextlib.suppress(BaseException):
                await self.close()

    def serve(self, *, concurrency: int | None = None) -> None:
        """Blocking entry point for a standalone worker process: run until
        SIGINT/SIGTERM, then close the store cleanly. Call it from a script's top
        level — no `asyncio.run` boilerplate. Use `run()` / `background()` instead
        when you already have a running event loop."""

        async def _main() -> None:
            # Signals are installed here rather than in run(): serve() is the entry
            # point that owns the process. run()/background() embed the worker in
            # someone else's process, where taking SIGINT/SIGTERM replaces the
            # host's own shutdown handler for good.
            remove_signal_handlers = self._install_signal_handlers()
            self._owns_loop = True
            try:
                await self.run(concurrency=concurrency)
            finally:
                self._owns_loop = False
                remove_signal_handlers()
                await self._close_if_owned()

        asyncio.run(_main())

    def _report(self, exc: BaseException, **info: Any) -> None:
        if self._on_error is None:
            return
        try:
            self._on_error(exc, info)
        except BaseException:  # noqa: BLE001 - a hook must never take the worker down
            # But not silently: a hook that raises reports nothing, and the
            # error it was handed is lost with it. Logged once per worker — a
            # broken hook fails the same way on every call, and a claim failing
            # in a loop would otherwise write this four times a second.
            if not self._hook_failure_logged:
                self._hook_failure_logged = True
                _log.exception(
                    "cairnq worker: on_error raised while reporting %r (%s); the "
                    "report was lost, and further failures of this hook will "
                    "not be logged",
                    exc,
                    info,
                )

    # ----------------------------------------------------------------- run loop
    async def run(self, *, concurrency: int | None = None) -> None:
        # A per-run override stays local, as in the TS SDK — it must not stick to
        # the worker and silently apply to the next run(). Clamped: at 0 the
        # loop would await asyncio.wait(set()), which raises.
        concurrency = max(1, concurrency or self._concurrency)
        # Loudly, because the alternative is a run() that returns at once having
        # done nothing — which reads as a worker with an empty queue. Only a
        # worker that has already run: a stop that lands before the first run()
        # has started (background() exiting at once) is an ordinary stop.
        if self._stop.is_set() and self._has_run:
            raise RuntimeError(
                "this Worker was stopped and cannot run again; create a new Worker"
            )
        self._has_run = True
        self._loop = asyncio.get_running_loop()
        await self._store.connect()
        # Reported before the first claim, so a worker that is claiming is listed.
        # A failed report goes to on_error as phase "presence": the next one
        # retries, and no task depends on it.
        presence = await start_presence(
            self._store,
            self._presence_interval_ms,
            lambda: {
                "worker_id": self._worker_id,
                "queues": self._queues,
                "names": list(self._handlers),
            },
            lambda exc: self._report(exc, phase="presence"),
        )
        # The calls in flight — `concurrency` counts these, so the set's size is
        # the budget. How many tasks they carry is the batch sizes' business.
        running: set[asyncio.Task] = set()
        try:
            while not self._stop.is_set():
                # `concurrency` counts calls, so the calls in flight *are* the
                # running tasks — a batch holding 256 tasks is one of them.
                free = concurrency - len(running)
                if free <= 0:
                    # Wait for a slot rather than polling for one. _run_call never
                    # raises, so waiting on it cannot surface an exception here.
                    # A stop ends the wait too: with a grace period, leaving the
                    # loop is what starts the clock the drain enforces.
                    stopped = asyncio.ensure_future(self._stop.wait())
                    try:
                        await asyncio.wait(
                            {*running, stopped}, return_when=asyncio.FIRST_COMPLETED
                        )
                    finally:
                        stopped.cancel()
                    continue
                if self._planner.empty:
                    await self._idle(self._poll)
                    continue
                self._freed.clear()
                try:
                    claimed = await self._store.claim_session(
                        queues=self._queues,
                        worker_id=self._worker_id,
                        lease_ms=self._lease_ms,
                        # Only what this worker can run. Queues do not partition
                        # work by task name, so another worker's tasks would
                        # otherwise be claimed here and failed for want of a
                        # handler. And of those, only what it can run *now*:
                        # work behind a resource at capacity is not claimable
                        # by this worker, so it must not be what opens the
                        # transaction. Read after _freed is cleared, so a
                        # release landing from here on is not missed.
                        names=self._planner.open_names(),
                        plan=lambda claim, heads, free=free: self._planner.plan(
                            free, claim, heads, self._deliveries
                        ),
                    )
                except Exception as exc:
                    # A claim can fail transiently (lock contention, a dropped
                    # connection). Report it and keep polling — one bad poll must
                    # not end the worker.
                    self._report(exc, phase="claim")
                    await self._sleep_or_stop(CLAIM_ERROR_BACKOFF_S)
                    continue
                if not claimed:
                    await self._idle(self._poll, self._freed)
                    continue
                for src, calls in claimed:
                    for reg, group in calls:
                        # Charged before the handler starts and refunded when the
                        # HANDLER ends — which is not always when the call does. A
                        # call abandoned at max_run_ms is over as far as the worker
                        # is concerned, and gives its concurrency slot back at
                        # once; but the thread it stopped waiting for may still be
                        # holding the GPU the resource stands for, and a unit
                        # refunded then would start a second one beside it.
                        self._planner.acquire(src.resource)
                        watch = None
                        if reg is not None and src.resource is not None:
                            watch = _HandlerWatch(reg)
                            reg = watch.reg

                        def settled(
                            fut: asyncio.Task,
                            resource: str | None = src.resource,
                            watch: _HandlerWatch | None = watch,
                        ) -> None:
                            running.discard(fut)

                            def refund() -> None:
                                self._planner.release(resource)
                                if resource is not None:
                                    self._freed.set()

                            if watch is None:
                                refund()
                            else:
                                watch.when_ended(refund)

                        # An unregistered name has nothing to run, so it never
                        # starts a handler or a heartbeat; everything else is one
                        # call, batched or not.
                        coro = (
                            self._fail_no_handler(group[0])
                            if reg is None
                            else self._run_call(reg, group)
                        )
                        fut = asyncio.create_task(coro)
                        if reg is not None:
                            self._unstarted[fut] = group
                        running.add(fut)
                        fut.add_done_callback(settled)
            # Out of the loop means out of the claiming business: the worker
            # stops being listed now, not once the calls it already has are done.
            if presence is not None:
                await presence.stop()
        except Exception:
            # Failed, so the stop above was never reached — but a run that
            # failed can still write: it is delisted as on a clean stop.
            if presence is not None:
                await presence.stop()
            raise
        except BaseException:
            # Cancelled, so the stop above was never reached (or was cut
            # short), and a run being cancelled cannot be made to wait on the
            # store: the reports end with the run, and the row lapses.
            if presence is not None:
                presence.end()
            raise
        finally:
            # Whatever ends the loop, nothing this worker started may outlive
            # run(): serve() closes the store as soon as it returns.
            await self._drain(running)
            self._loop = None

    async def _drain(self, running: set[asyncio.Task]) -> None:
        """Wait for the calls in flight. Without a grace period that is all; with
        one, the calls still running when it ends are abandoned."""
        pending = set(running)
        while pending:
            if self._grace_deadline is None:
                timeout = None
            else:
                assert self._loop is not None
                timeout = self._grace_deadline - self._loop.time()
                if timeout <= 0:
                    break
            # A later stop() may bring the deadline forward while this waits.
            self._grace_changed.clear()
            changed = asyncio.ensure_future(self._grace_changed.wait())
            try:
                done, _ = await asyncio.wait(
                    {*pending, changed}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
                )
            except asyncio.CancelledError:
                # The run itself was cancelled while it waited. That has
                # always reached the handlers, and run() has always
                # returned only once they were done with it: whoever
                # cancels a worker closes its store next. `asyncio.wait`
                # passes neither on by itself.
                for call in pending:
                    call.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                raise
            finally:
                changed.cancel()
            pending -= done
        if pending:
            await self._abandon(pending)

    async def _abandon(self, calls: set[asyncio.Task]) -> None:
        """Give back the tasks of calls whose handler outlasted the grace period.

        Lease-lost first, so nothing the handler does from here on is recorded;
        then the release; and only then the cancellation, so that a handler
        cannot be interrupted while its task still reads as this worker's.

        A call that was dispatched but has not started yet — the claim that
        produced it returned after the grace period was already over — has
        no contexts to find. It is cancelled first, which keeps its handler
        from ever starting, and its tasks are released like the others."""
        # Taken out of `_live` before abort_event wakes a handler: a call no
        # longer there has been given back, and its return or exception must
        # not settle the task behind a release that may still be in flight.
        ctxs = [ctx for call in calls for ctx in self._live.pop(call, [])]
        for call in calls:
            tasks = self._unstarted.pop(call, None)
            if tasks is not None:
                call.cancel()
                ctxs.extend(self._context(task) for task in tasks)
        for ctx in ctxs:
            ctx._mark_lease_lost()
        await self._settle_each(ctxs, self._safe_release)
        # A call that was already past its handler has had its chance to finish
        # on its own while the releases were written; what is left is cancelled.
        _, still = await asyncio.wait(calls, timeout=0)
        for call in still:
            call.cancel()
        await asyncio.gather(*calls, return_exceptions=True)

    def _track(self, ctxs: list[TaskContext]) -> None:
        """Record the contexts of the call running in the current asyncio task,
        for as long as that task lives."""
        call = asyncio.current_task()
        if call is None:
            return
        self._unstarted.pop(call, None)
        self._live[call] = ctxs
        call.add_done_callback(lambda done: self._live.pop(done, None))

    def _deliveries(
        self, claimed: list[Task], regs: dict[str, _Registration]
    ) -> list[tuple[_Registration | None, list[Task]]]:
        """Split one claim into handler calls, each with the registration to run it.

        A claim is filtered by queue and by the names this worker handles, so it
        comes back mixed; batch size is per name (one embedding call wants 256
        texts, one Docling parse wants exactly 1). So group by name, then chunk
        each group by that name's size. Names registered without `batch` come back
        as one-task calls, as do names not registered at all — reachable only if a
        handler is unregistered mid-run, and dispatched to `_fail_no_handler`.

        The registration rides along because this is where it was resolved;
        looking it up again at the call site would put "is this name batched" in
        two places. It is resolved against the registrations the claim was
        planned with, not the ones standing now — see `_ClaimPlanner.plan`.
        """
        by_name: dict[str, list[Task]] = defaultdict(list)
        for task in claimed:
            by_name[task.name].append(task)
        out: list[tuple[_Registration | None, list[Task]]] = []
        for name, group in by_name.items():
            reg = regs.get(name)
            size = (reg.batch if reg else None) or 1
            out.extend((reg, group[i : i + size]) for i in range(0, len(group), size))
        return out

    def _context(self, task: Task) -> TaskContext:
        return TaskContext(
            self._store,
            task,
            self._worker_id,
            self._lease_ms,
            retry_backoff_ms=self._retry_backoff_ms,
            retry_backoff_max_ms=self._retry_backoff_max_ms,
            stopping=self._stop.is_set,
        )

    async def _fail_no_handler(self, task: Task) -> None:
        """Record a claimed task this worker cannot run. Reachable only if a name
        is unregistered mid-run — the claim filters on the registered names — so
        it does not start a handler or a heartbeat for a task it will not run."""
        try:
            await self._safe_fail(
                self._context(task),
                error_envelope(
                    type="NoHandler",
                    code="no_handler",
                    message=f"no handler registered for {task.name!r}",
                    retryable=False,
                ),
                retryable=False,
            )
        except Exception as exc:  # noqa: BLE001 - reported, never fatal
            # Reported rather than swallowed, as in the TS twin: this is a store
            # write that failed while finalizing a task, which on_error exists to
            # surface. Swallowing it leaves the task to sit until its lease
            # expires with nothing anywhere saying why.
            self._report(exc, phase="execute", task_id=task.id)

    async def _run_call(self, reg: _Registration, tasks: list[Task]) -> None:
        """Run one handler call to completion — one task, or a whole batch. Never
        raises: a task-level failure is reported through on_error and the loop
        moves on.

        One lifecycle for both delivery modes, because a single-task handler *is*
        the one-element case: the same heartbeat covers the call, the same
        classifier reads its exception, and the same rule settles what is left.
        Only two things vary — how the handler is called, and where a leftover
        task's result comes from — so those are the only two branches below.

        The contract is single: **when the handler returns, every task it did not
        settle itself is settled by how the call ended.** Returning succeeds them,
        raising fails them (retryably, or as the raised TaskError says). That is
        what keeps the ordinary cases free of bookkeeping — a handler that just
        returns has finished 256 tasks — while still letting it pick individual
        tasks off with `item.succeed()` / `item.fail()` as it goes.

        For a batch, a returned mapping of task id -> result fills in results for
        the tasks left over; anything else returned is ignored, and unmentioned
        tasks succeed with no result (the common shape, where the handler's output
        went to a database rather than into the task row). For a single task the
        return value simply is the result.
        """
        ctxs = [self._context(t) for t in tasks]
        self._track(ctxs)
        if (
            self._grace_deadline is not None
            and self._loop is not None
            and self._loop.time() >= self._grace_deadline
        ):
            # Claimed by a poll still in flight when the stop's grace period
            # ended, and started before the worker got to abandoning it. The
            # handler must not run for a task that is being given back. The
            # contexts are tracked, so the abandonment releases them as well
            # if it gets there first; the second release finds nothing to do.
            for ctx in ctxs:
                ctx._mark_lease_lost()
            await self._settle_each(ctxs, self._safe_release)
            return
        batched = reg.batch is not None
        # What the handler is given: a sync handler runs on a thread, where it
        # can use only the blocking face of a context.
        given: list[Any] = ctxs
        if not reg.is_async:
            loop = asyncio.get_running_loop()
            given = [SyncTaskContext(ctx, loop) for ctx in ctxs]
        if batched:
            args: tuple[Any, ...] = (given,)
        else:
            args = (given[0], tasks[0].payload) if reg.wants_payload else (given[0],)
        hb = asyncio.create_task(self._heartbeat_loop(ctxs))
        try:
            try:
                result = await self._attempt(lambda: _call(reg.fn, reg.is_async, *args), ctxs)
            except Exception as exc:
                if asyncio.current_task() not in self._live:
                    return
                envelope, retryable = self._outcome_of(exc, tasks[0].name)
                # A LostLease is about one task: the one whose write was
                # refused, whose context is flagged by now. Recording anything
                # more for that task would be refused too, so it is left alone
                # — and it is the only one. The rest of a batch are not known
                # to have lost theirs and are failed like the leftovers of any
                # other raised error (a write the store refuses in turn for
                # one that has); leaving them as well, which this used to do, parked
                # every one of them until its lease expired, with an attempt
                # spent and nothing recorded as to why.
                left = (
                    [c for c in ctxs if not c.lost_lease]
                    if isinstance(exc, LostLease)
                    else ctxs
                )
                await self._settle_each(
                    left, lambda c: self._safe_fail(c, envelope, retryable=retryable)
                )
                return
            if asyncio.current_task() not in self._live:
                return
            # A batch handler's return maps task id -> result; a single-task
            # handler's return *is* the result. Anything else a batch returns is
            # ignored, so its leftovers succeed with no result — hence the empty
            # mapping rather than falling through to `result`.
            results = (result if isinstance(result, dict) else {}) if batched else None
            await self._settle_each(
                ctxs,
                lambda c: self._succeed_one(
                    c, results.get(c.task_id) if results is not None else result
                ),
            )
        except Exception as exc:
            self._report(exc, phase="execute", task_id=tasks[0].id)
        finally:
            hb.cancel()
            with contextlib.suppress(BaseException):
                await hb

    def _outcome_of(
        self, exc: BaseException, name: str
    ) -> tuple[dict[str, Any], bool]:
        """How an attempt that ended badly is recorded: (envelope, retryable).

        One classifier for both delivery modes, so a handler error cannot mean
        different things depending on how its task happened to be delivered. A
        `LostLease` is classified like any other error; which tasks it is
        recorded *for* is the caller's decision — see `_run_call`."""
        if isinstance(exc, _AttemptTimeout):
            # Retryable, so backoff / max_attempts / cancel-wins all apply
            # exactly as for a raised exception.
            return _timeout_envelope(name, self._max_run_ms), True
        if isinstance(exc, _HandlerCancelled):
            return _cancelled_envelope(name), True
        # Everything else is what a handler could equally have passed to
        # ctx.fail(), so it goes through the same normalizer — a TaskError keeps
        # its own retryability, anything else is retryable.
        return as_envelope(exc, True)

    # Both settlement paths write through the store rather than through the
    # context. `TaskContext._owned` short-circuits once a lease is known lost,
    # which is there to stop a *zombie handler* writing after its attempt was
    # abandoned — but these run after the handler is done, on the worker's own
    # authority. Ownership is still enforced by each statement, so a task whose
    # lease really was lost writes nothing either way.

    async def _succeed_one(self, ctx: TaskContext, result: Any) -> None:
        """Finalize one task the handler left for the worker to decide — the tail
        of both delivery modes.

        Includes the unserializable-result rule: the handler succeeded but its
        value cannot cross the JSON protocol, which is deterministic, so it fails
        permanently rather than being redelivered to fail the same way every
        attempt."""
        if ctx.settled:
            return
        try:
            # complete (not succeed): finalizes as canceled if a cancel was
            # requested while the handler ran, else succeeded.
            await self._store.complete(
                task_id=ctx.task_id,
                worker_id=self._worker_id,
                attempt=ctx.attempt,
                result=result,
            )
            ctx._mark_settled()
        except LostLease:
            ctx._mark_lease_lost()
        except SerializationError as exc:
            await self._safe_fail(
                ctx,
                error_envelope(
                    type="SerializationError",
                    code="unserializable_result",
                    message=f"handler result is not JSON-serializable: {exc}",
                    retryable=False,
                ),
                retryable=False,
            )

    async def _settle_each(
        self,
        ctxs: list[TaskContext],
        settle: Callable[[TaskContext], Awaitable[None]],
    ) -> None:
        """Settle every task the handler did not settle itself, concurrently,
        reporting rather than raising. Each task keeps its own attempt count and
        backoff — they are separate tasks that happened to be delivered together.

        return_exceptions, because one task's write failing must not abandon the
        rest of the batch mid-settlement — the others still hold leases and would
        sit `running` until expiry. Each outcome is reported against the task it
        belongs to; without that, an operator learns a settlement failed somewhere
        in a batch of 256."""
        left = [c for c in ctxs if not c.settled]
        if not left:
            return
        outcomes = await asyncio.gather(
            *(settle(c) for c in left), return_exceptions=True
        )
        for ctx, outcome in zip(left, outcomes):
            if isinstance(outcome, BaseException):
                self._report(outcome, phase="execute", task_id=ctx.task_id)

    async def _attempt(
        self, invoke: Callable[[], Awaitable[Any]], ctxs: list[TaskContext]
    ) -> Any:
        """Run one attempt — of one task or of a whole batch — bounded by
        max_run_ms when set.

        On timeout the attempt is abandoned: every context it covers is flagged
        lease-lost first (so a handler that survives cancellation can never write
        again, nor settle anything behind the worker's back — see
        TaskContext._owned), then the handler task is cancelled and left to die at
        its next await. The caller records the handler_timeout failure; lease
        recovery is NOT involved, so redelivery is immediate."""
        # A task of its own even without a ceiling, because that is what tells
        # the two cancellations apart: the handler ending in a CancelledError of
        # its own making leaves `runner` cancelled and this coroutine untouched,
        # while the worker's own task being cancelled raises here and leaves
        # `runner` to be told. Awaiting the handler inline cannot distinguish
        # them, and `Task.cancelling()` — which could — is 3.11+.
        runner = asyncio.create_task(invoke())
        timeout = None if self._max_run_ms is None else self._max_run_ms / 1000
        try:
            done, _ = await asyncio.wait({runner}, timeout=timeout)
        except asyncio.CancelledError:
            runner.cancel()
            runner.add_done_callback(_consume_result)
            # serve() owns the loop. Returning to asyncio.run now would
            # cancel the handler a second time during its async cleanup.
            # An embedded worker can leave cleanup on the host's loop.
            if self._owns_loop or asyncio.current_task() in self._live:
                await asyncio.wait({runner}, timeout=timeout)
            raise
        if done:
            if runner.cancelled():
                try:
                    runner.result()
                except asyncio.CancelledError as cancelled:
                    # Chained, so the traceback says where it was raised.
                    raise _HandlerCancelled from cancelled
            return runner.result()  # or re-raises what the handler raised
        for ctx in ctxs:
            ctx._mark_lease_lost()
        runner.cancel()
        # Not awaited: a handler that shields itself from cancellation would
        # otherwise hold this slot for exactly the hang the ceiling exists for.
        runner.add_done_callback(_consume_result)
        raise _AttemptTimeout

    async def _heartbeat_loop(self, ctxs: list[TaskContext]) -> None:
        """One statement per beat, however many tasks the call covers — a
        single-task handler is just the one-element case.

        Only tasks still in play are renewed. A task the handler already settled
        is terminal, and re-leasing it would be a write against a row nobody owns;
        that is also why an absence is only read as lease loss after re-checking
        `settled`, since the handler may have finalized the task while this beat
        was in flight, which takes the row out of `running` and out of the reply.
        A task genuinely missing lost its lease (another worker recovered it), so
        its context is flagged and the handler stops being able to write through
        it — only that one, never its neighbours.
        """
        try:
            while True:
                await asyncio.sleep(self._hb_interval / 1000)
                live = [c for c in ctxs if not c.settled and not c.lost_lease]
                if not live:
                    return
                try:
                    renewed = await self._store.heartbeat_batch(
                        task_ids=[c.task_id for c in live],
                        attempts=[c.attempt for c in live],
                        worker_id=self._worker_id,
                        lease_ms=self._lease_ms,
                    )
                except Exception as exc:
                    self._report(exc, phase="execute", task_id=live[0].task_id)
                    continue
                for ctx in live:
                    if ctx.task_id in renewed:
                        # Cancellation rides along on the write we were making
                        # anyway, so ctx.canceled() stays free here too.
                        ctx._observe_cancel(renewed[ctx.task_id])
                    elif not ctx.settled:
                        ctx._mark_lease_lost()
        except asyncio.CancelledError:
            return

    async def _safe_release(self, ctx: TaskContext) -> None:
        """Give one abandoned task back to the queue. The context is marked
        settled whatever the write did: the worker is finished with this task,
        and nothing may settle it again behind a worker that has stopped. A
        release that could not be written leaves the task to lease recovery,
        which is what every task got before there was one."""
        try:
            await self._store.release(
                task_id=ctx.task_id, worker_id=self._worker_id, attempt=ctx.attempt
            )
        except LostLease:
            pass
        finally:
            ctx._mark_settled()

    async def _safe_fail(
        self, ctx: TaskContext, envelope: dict[str, Any], *, retryable: bool
    ) -> None:
        try:
            await self._store.fail(
                task_id=ctx.task_id,
                worker_id=self._worker_id,
                attempt=ctx.attempt,
                error=envelope,
                retryable=retryable,
                delay_ms=fail_delay_ms(
                    ctx.attempt,
                    retryable=retryable,
                    base_ms=self._retry_backoff_ms,
                    max_ms=self._retry_backoff_max_ms,
                ),
            )
            ctx._mark_settled()
        except LostLease:
            pass

    async def _idle(self, poll_ms: int, freed: asyncio.Event | None = None) -> None:
        """The empty-poll sleep. A store with a push channel (Postgres
        LISTEN/NOTIFY) cuts it short when a task on this worker's queues
        becomes claimable; stop() interrupts it either way. Both sides bound
        themselves at the poll interval, so the poll fallback — which also
        drives lease recovery — never stretches.

        `freed` is the third way out: a claim can come back empty because a
        resource is at capacity, not because the queue is — and the release that
        reopens it is local, so nothing on the store announces it."""
        racers = {
            asyncio.create_task(self._store.claim_wake(self._queues, poll_ms)),
            asyncio.create_task(self._sleep_or_stop(poll_ms / 1000)),
        }
        if freed is not None:
            racers.add(asyncio.create_task(freed.wait()))
        _, pending = await asyncio.wait(racers, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
            with contextlib.suppress(BaseException):
                await t

    async def _sleep_or_stop(self, seconds: float) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)

    def _install_signal_handlers(self) -> Callable[[], None]:
        """Take SIGINT/SIGTERM for the duration of serve(). Returns the undo."""
        loop = asyncio.get_running_loop()
        installed: list[signal.Signals] = []
        previous: dict[signal.Signals, Any] = {}

        def remove() -> None:
            for sig in installed:
                with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
                    loop.remove_signal_handler(sig)
            installed.clear()
            for sig, old in previous.items():
                signal.signal(sig, old)
            previous.clear()

        def handle() -> None:
            # Stand down after the first signal, so a second Ctrl-C reaches
            # Python's default and interrupts a worker that will not drain.
            remove()
            self.stop()

        def forward(_sig: int, _frame: FrameType | None) -> None:
            loop.call_soon_threadsafe(handle)

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, handle)
                installed.append(sig)
            except NotImplementedError:
                # Windows event loops lack add_signal_handler. Only serve()
                # on the main thread can install process handlers directly.
                with contextlib.suppress(RuntimeError, ValueError):
                    previous[sig] = signal.signal(sig, forward) or signal.SIG_DFL
            except (RuntimeError, ValueError):
                pass  # not the main thread
        return remove

    @contextlib.asynccontextmanager
    async def background(self, *, concurrency: int | None = None):
        """Run the worker in the same process (deployment mode A).

        ``run()`` can fail before the body has done anything — a database that
        will not open, a migration that will not apply, a protocol version this
        SDK does not speak. Suppressing that (as this used to) left the block
        looking like it succeeded while no worker was running at all, and nothing
        anywhere said why. Only cancellation is swallowed now.

        If the body returned, the worker's failure is what the caller hears: a
        result produced with no worker running is not a success worth reporting
        quietly. If the body raised, its own error wins — it is the caller's
        code, and replacing it would hide what they were actually doing — with
        the worker's failure attached as ``__cause__`` so the root of it stays
        reachable. Mirrors background() in the TypeScript SDK.
        """
        runner = asyncio.create_task(self.run(concurrency=concurrency))

        async def shutdown() -> BaseException | None:
            """Stop the worker and hand back what run() failed with, if anything."""
            self.stop()
            failure: BaseException | None = None
            try:
                await runner
            except asyncio.CancelledError:
                pass
            except BaseException as exc:  # noqa: BLE001 - re-raised by the caller below
                failure = exc
            await self._close_if_owned()
            return failure

        try:
            yield self
        except BaseException as exc:
            failure = await shutdown()
            if failure is not None and exc.__cause__ is None:
                exc.__cause__ = failure
            raise
        failure = await shutdown()
        if failure is not None:
            raise failure
