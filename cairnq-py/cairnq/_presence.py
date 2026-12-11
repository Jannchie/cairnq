"""Worker presence: who is there to run a task.

A task nobody claims looks the same whether no worker handles its name or every
worker that does is busy — `queued`, and staying so. A worker leaves no trace in
the task table until it claims something, so each one reports itself in
`cairnq_workers` instead (see 0013_workers.sql): a row written when it starts
and renewed on a timer, removed when it stops, and left to lapse when it dies.

Presence is not ownership. Nothing in the claim path reads it, and a wrong or
missing row costs a diagnostic, never a task.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ParamSpec, TypeVar

from .errors import TaskTimeout

if TYPE_CHECKING:
    from .store.base import TaskStore

#: How often a worker reports itself unless told otherwise.
DEFAULT_PRESENCE_INTERVAL_MS = 15_000
#: A report stands for this many intervals. Three, so a worker has to miss two
#: beats in a row — a long GC pause, a slow write behind a busy database —
#: before it reads as gone while it is still running.
PRESENCE_TTL_BEATS = 3


def _array(value: Any) -> list[str]:
    return list(json.loads(value) if isinstance(value, str) else value)


@dataclass(frozen=True)
class WorkerInfo:
    """One running worker, as it last reported itself."""

    worker_id: str
    #: The queues it claims from.
    queues: list[str]
    #: The task names it has handlers for.
    names: list[str]
    started_at_ms: int
    #: Its last report.
    heartbeat_at_ms: int
    #: Until when that report stands; past it the worker counts as gone.
    alive_until_ms: int

    @classmethod
    def from_row(cls, row: Any) -> WorkerInfo:
        # SQLite stores the two lists as JSON text and Postgres as text[].
        return cls(
            worker_id=row["worker_id"],
            queues=_array(row["queues"]),
            names=_array(row["names"]),
            started_at_ms=int(row["started_at_ms"]),
            heartbeat_at_ms=int(row["heartbeat_at_ms"]),
            alive_until_ms=int(row["alive_until_ms"]),
        )

    def serves(self, name: str, queue: str | None = None) -> bool:
        """Whether this worker would claim a task of this name — from this
        queue, when one is given."""
        return name in self.names and (queue is None or queue in self.queues)


class Presence:
    """The beat that keeps one worker's row alive for as long as it runs.

    On its own timer rather than in the claim path: an idle worker polls without
    taking a write lock at all, and a report every poll would hand that back."""

    def __init__(
        self,
        store: TaskStore,
        interval_ms: int,
        describe: Callable[[], dict[str, Any]],
        report: Callable[[BaseException], None],
    ) -> None:
        self._store = store
        self._interval_ms = interval_ms
        #: Read on every beat, so a handler registered later is reported too.
        self._describe = describe
        self._report = report
        self._done = asyncio.Event()
        self._beats: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Report now, then on every interval. Returns once the first report is
        in, so a worker that has started claiming is already visible."""
        await self._beat()
        self._beats = asyncio.create_task(self._run())

    def end(self) -> None:
        """Stop reporting, and leave the row to lapse as a dead worker's would.

        For a run that ends without a clean stop — cancelled, or failed. It
        writes nothing, because a run being cancelled cannot be made to wait
        on the store; what it must not do is keep a timer going that reports
        a worker which no longer runs."""
        self._done.set()

    async def stop(self) -> None:
        """Stop reporting and take the row away, so a worker that stopped
        cleanly is gone at once instead of when its last report lapses."""
        self._done.set()
        if self._beats is not None:
            await self._beats
        try:
            await self._store.worker_gone(self._describe()["worker_id"])
        except Exception as exc:
            self._report(exc)

    async def _run(self) -> None:
        while not self._done.is_set():
            # Not a cancellable sleep: a report cut off mid-write is worse than
            # one that finishes a moment after the worker was told to stop.
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._done.wait(), self._interval_ms / 1000)
            if not self._done.is_set():
                await self._beat()

    async def _beat(self) -> None:
        """Never raises: a report that failed is retried by the next one, and
        the worker's tasks do not depend on it."""
        try:
            await self._store.worker_beat(
                **self._describe(), ttl_ms=self._interval_ms * PRESENCE_TTL_BEATS
            )
            # Lapsed rows have no owner left to remove them; whoever is alive
            # sweeps.
            await self._store.worker_gone()
        except Exception as exc:
            self._report(exc)


async def start_presence(
    store: TaskStore,
    interval_ms: int,
    describe: Callable[[], dict[str, Any]],
    report: Callable[[BaseException], None],
) -> Presence | None:
    """Start a worker's beat — or do nothing, for an interval of 0."""
    if interval_ms == 0:
        return None
    presence = Presence(store, interval_ms, describe, report)
    await presence.start()
    return presence


async def explain_timeout(store: TaskStore, timeout: TaskTimeout) -> None:
    """Say who was there to run a task that timed out still queued.

    One read, on the timeout path only. A lookup that fails leaves the timeout
    as it was: the caller is owed the TaskTimeout, not whatever went wrong while
    explaining it."""
    task = timeout.task
    if task is None or not task.queued:
        return
    try:
        workers = await store.list_workers()
    except Exception:
        return  # the timeout stands unexplained
    timeout.explain(sum(1 for w in workers if w.serves(task.name, task.queue)))


_P = ParamSpec("_P")
_T = TypeVar("_T")


def explains_timeout(
    wait: Callable[_P, Awaitable[_T]],
) -> Callable[_P, Coroutine[Any, Any, _T]]:
    """Decorate a `wait` method of something holding a `_store`: a TaskTimeout
    leaving it has been through `explain_timeout` first."""

    @functools.wraps(wait)
    async def explained(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        try:
            return await wait(*args, **kwargs)
        except TaskTimeout as timeout:
            await explain_timeout(args[0]._store, timeout)  # type: ignore[attr-defined]
            raise

    return explained
