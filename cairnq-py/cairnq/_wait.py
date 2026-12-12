from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from ._ids import now_ms
from .errors import TaskTimeout
from .models import Task, TaskRef
from .store.base import DoneWatch, TaskStore

DEFAULT_WAIT_TIMEOUT_MS = 30_000
DEFAULT_POLL_MS = 100
MAX_POLL_MS = 500
# The ceiling while the store is pushing the task's completion. The poll is then
# only a guard against a push that never arrives — a listener connection that
# died without saying so — and that is what this bounds: such a wait notices up
# to this late, in exchange for a tenth of the reads.
PUSHED_MAX_POLL_MS = 5_000
_GROWTH = 1.5


def next_poll_ms(current: int, max_ms: int) -> int:
    """Grow the polling interval towards the ceiling.

    wait() has no idea whether the task takes 50ms or an hour. Starting tight
    keeps short tasks snappy; growing keeps a long wait from costing a read every
    100ms for its whole duration. The +1 keeps truncation from pinning tiny
    intervals: int(1 * 1.5) == 1 would otherwise never grow past 1."""
    return min(max_ms, max(current + 1, int(current * _GROWTH)))


async def _poll(
    probe: Callable[[], Awaitable[TaskRef | None]],
    read: Callable[[], Awaitable[Task | None]],
    wake: Callable[[TaskRef | None, int], Awaitable[None]],
    pushed: Callable[[], bool],
    subject: str,
    key: str | None,
    *,
    timeout_ms: int,
    poll_ms: int = DEFAULT_POLL_MS,
    max_poll_ms: int | None = None,
) -> Task:
    """Poll `probe` until it reports a terminal status, then return the full task
    via `read`; or raise once the timeout elapses.

    The loop's repeated read is the status-only `probe` (see get_status.sql): a
    waiting caller asks nothing but "is it finished yet", and re-reading the
    whole row would drag the payload back — and re-parse it — on every beat for
    the life of the wait. The full row is read once, when the probe turns
    terminal or, on the timeout beat, for the error's snapshot. Between the
    probe and that read the row can vanish (purge) or the key repoint
    (`replace`); a read that comes back empty or non-terminal is simply not
    finished, and the loop keeps polling.

    `wake` is what the loop sleeps on between reads: a store with a push channel
    (Postgres) cuts it short when the task goes terminal, but the re-probe is the
    source of truth either way, so a plain sleep is always a correct answer.

    What `wake` must not do is start listening only once it is called. The probe
    is a round trip, and a task that finishes during it has already sent its one
    notification by the time the loop gets round to waiting — so both callers
    hand in a wake backed by a watch opened *before* the probe it follows (see
    TaskStore.task_done_watch).

    `pushed` says whether that push is live right now. While it is, and the
    caller named no ceiling, the interval keeps growing past the usual one. Two
    schedules run side by side rather than one interval being stretched and
    clamped: a nap taken without the push is then exactly the nap this loop
    would have taken had the push never existed. And a nap is only a pushed one
    when the push was live before the probe as well as after it — a listener
    that came up mid-read may have missed the completion the read did not see
    either."""
    deadline = now_ms() + timeout_ms
    interval = poll_ms
    pushed_interval = poll_ms
    ceiling = MAX_POLL_MS if max_poll_ms is None else max_poll_ms
    pushed_ceiling = PUSHED_MAX_POLL_MS if max_poll_ms is None else max_poll_ms
    while True:
        covered = pushed()
        ref = await probe()
        remaining = deadline - now_ms()
        # The one full-read site: when the probe says finished, or on the
        # timeout beat for the error's stuck-in-what-state snapshot. No ref
        # means no row, so there is nothing for a read to add to either case.
        task = await read() if ref is not None and (ref.is_terminal or remaining <= 0) else None
        if task is not None and task.is_terminal:
            return task
        if remaining <= 0:
            raise TaskTimeout(
                ref.id if ref is not None else subject,
                timeout_ms=timeout_ms,
                task=task,
                key=key,
            )
        nap = pushed_interval if covered and pushed() else interval
        await wake(ref, min(nap, remaining))
        interval = next_poll_ms(interval, ceiling)
        pushed_interval = next_poll_ms(pushed_interval, pushed_ceiling)


async def poll_wait(
    store: TaskStore,
    task_id: str,
    *,
    timeout_ms: int,
    poll_ms: int = DEFAULT_POLL_MS,
    max_poll_ms: int | None = None,
) -> Task:
    """Poll the task's status until terminal or the timeout elapses. Returns the
    terminal Task (any status). Raises TaskTimeout, leaving the task running.

    `poll_ms` is the *first* interval; it backs off towards `max_poll_ms`. Left
    as None, that ceiling is 500 — or 5000 while the store is pushing the task's
    completion (Postgres with LISTEN up), where a poll only guards against a
    lost push. Given, it is used as is, pushed or not."""

    watch = store.task_done_watch(task_id)

    async def wake(_ref: TaskRef | None, ms: int) -> None:
        await watch.wait(ms)

    try:
        return await _poll(
            lambda: store.get_status(task_id),
            lambda: store.get(task_id),
            wake,
            # A watch from a store written before `live` existed does not say;
            # that reads as not pushed.
            lambda: getattr(watch, "live", False) is True,
            task_id,
            None,
            timeout_ms=timeout_ms,
            poll_ms=poll_ms,
            max_poll_ms=max_poll_ms,
        )
    finally:
        watch.close()


async def poll_wait_by_key(
    store: TaskStore,
    key: str,
    *,
    timeout_ms: int,
    poll_ms: int = DEFAULT_POLL_MS,
    max_poll_ms: int | None = None,
) -> Task:
    """The same wait, following a key instead of an id.

    The key is re-resolved on every probe, because that is what a key means: a
    pointer to the task that is *current* under it. A `replace` landing mid-wait
    moves the wait onto the new task rather than reporting the cancellation of
    the old one, and a key that points at nothing yet is simply not finished — it
    polls until something appears, the same way waiting on an id that does not
    exist yet does.

    There is nothing to subscribe to before the key resolves, so those naps are
    plain sleeps. Once it resolves the task is watched like any other — but the
    id only became known from a probe, so that probe ran unwatched: the first
    wake after the key resolves (or repoints) opens the watch and returns at
    once, and the re-probe that follows is the one taken with the watch in
    place.

    The push never relaxes this wait's ceiling. It announces a task finishing,
    not a key being repointed: after a `replace` of a running task the key
    already names the new task while the old one, the one being watched, is
    still winding down. Only the poll finds that out."""
    watched: tuple[str, DoneWatch] | None = None

    async def wake(ref: TaskRef | None, ms: int) -> None:
        nonlocal watched
        if watched is not None and (ref is None or watched[0] != ref.id):
            watched[1].close()
            watched = None
        if ref is None:
            await asyncio.sleep(ms / 1000)
        elif watched is None:
            watched = (ref.id, store.task_done_watch(ref.id))
        else:
            await watched[1].wait(ms)

    try:
        return await _poll(
            lambda: store.get_status_by_key(key),
            lambda: store.get_by_key(key),
            wake,
            lambda: False,
            key,
            key,
            timeout_ms=timeout_ms,
            poll_ms=poll_ms,
            max_poll_ms=max_poll_ms,
        )
    finally:
        if watched is not None:
            watched[1].close()
