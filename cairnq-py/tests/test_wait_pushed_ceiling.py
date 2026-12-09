"""A wait polls even where the store pushes completions, because a push is never
required to arrive. With the push live that poll is only a guard, and it used to
run on the same 100 -> 500ms schedule as a wait with nothing else to go on: 128
callers waiting on Postgres cost some 256 status reads a second while LISTEN was
doing the actual work. The ceiling now relaxes to 5s for as long as the push
covers the wait, and only then.

The Node twin (test/wait-pushed-ceiling.test.ts) asserts the same behaviors.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from cairnq._wait import MAX_POLL_MS, PUSHED_MAX_POLL_MS
from cairnq.store.base import DoneWatch

from .conftest import FakeExecutor
from .helpers import succeed_next, wait_for

# The naps a wait asks for when it starts at 100ms and grows 1.5x a beat.
UNPUSHED = [100, 150, 225, 337, 500, 500, 500, 500, 500, 500, 500, 500]
PUSHED = [100, 150, 225, 337, 505, 757, 1135, 1702, 2553, 3829, 5000, 5000]
LONG = 3_600_000


async def naps_of(client, wait, live, beats: int = len(PUSHED)) -> list[int]:
    """Run a wait against a watch that naps for no time at all and records how
    long each nap was asked to be; the one queued task is finished after `beats`
    of them. The asks are the schedule, so nothing here waits on a clock."""
    naps: list[int] = []

    class Recording(DoneWatch):
        async def wait(self, timeout_ms: int) -> None:
            naps.append(timeout_ms)
            if len(naps) == beats:
                await succeed_next(client)
            # A wait that never ends would otherwise spin without a clock to
            # stop it.
            assert len(naps) <= beats + 3, "the wait outlived its task"

        @property
        def live(self) -> bool:
            return live(len(naps))

    store = client.store
    real_watch = store.task_done_watch
    store.task_done_watch = lambda task_id: Recording(store, task_id)
    try:
        await wait()
    finally:
        store.task_done_watch = real_watch
    return naps


def wait_by_id(client, **opts):
    async def run():
        task = await client.submit("job", {})
        return await client.wait(task.id, timeout_ms=LONG, **opts)

    return run


async def test_backs_off_to_5s_instead_of_500ms_while_the_push_is_live(client):
    assert PUSHED_MAX_POLL_MS == 5_000
    assert await naps_of(client, wait_by_id(client), lambda beat: True) == PUSHED


async def test_keeps_the_500ms_ceiling_when_nothing_is_pushing(client):
    assert MAX_POLL_MS == 500
    assert await naps_of(client, wait_by_id(client), lambda beat: False) == UNPUSHED


@pytest.mark.parametrize("live", [True, False])
@pytest.mark.parametrize("max_poll_ms", [300, 500, 20_000])
async def test_uses_a_ceiling_the_caller_names_as_is_pushed_or_not(client, max_poll_ms, live):
    # Including one that names the unpushed default: asking for 500 means 500.
    naps = await naps_of(
        client, wait_by_id(client, max_poll_ms=max_poll_ms), lambda beat: live, beats=16
    )
    assert max(naps) == max_poll_ms


async def test_relaxes_the_wait_inside_call_too(client):
    naps = await naps_of(
        client, lambda: client.call("job", {}, timeout_ms=LONG), lambda beat: True
    )
    assert naps == PUSHED


async def test_returns_to_the_unpushed_schedule_while_the_push_is_down_and_back_after(client):
    # Live, then lost for three beats, then live again. The naps taken without
    # the push are the ones a wait that never had it would take at that point.
    naps = await naps_of(
        client, wait_by_id(client), lambda beat: beat < 11 or beat >= 14, beats=16
    )
    assert naps[:11] == PUSHED[:11]
    assert naps[11:14] == [500, 500, 500]
    assert naps[14:] == [5_000, 5_000]


async def test_takes_no_pushed_nap_after_a_read_the_push_was_not_there_for(client):
    """The listener comes up while the status is being read: a completion that
    landed between the start of that read and the listener was pushed to nobody,
    so the nap that follows must be the short one. Here that is every beat — up
    at the end of each read, down again by the next."""
    store = client.store
    real_probe = store.get_status
    reads = 0

    async def counting_probe(task_id):
        nonlocal reads
        ref = await real_probe(task_id)
        reads += 1
        return ref

    store.get_status = counting_probe
    try:
        # Down before the read of each beat, up from the end of it until the nap.
        naps = await naps_of(client, wait_by_id(client), lambda beat: reads > beat)
    finally:
        store.get_status = real_probe
    assert naps == UNPUSHED


async def test_never_relaxes_a_wait_that_follows_a_key(client):
    """A push announces a task finishing, not a key being repointed: after a
    `replace` of a running task only the poll finds the new task."""

    async def run():
        await client.submit("job", {}, key="k")
        return await client.wait_by_key("k", timeout_ms=LONG)

    naps = await naps_of(client, run, lambda beat: True)
    # The first wake after the key resolves opens the watch and does not nap.
    assert naps == UNPUSHED[1:] + [500]


async def test_reports_no_push_from_a_store_that_has_none(client):
    watch = client.store.task_done_watch("t1")
    assert watch.live is False
    watch.close()


# ------------------------------------------------- the Postgres watch's verdict


def _store(listen=None):
    """A PostgresStore whose executor listens the way `listen` says, or not at
    all. The listener policy runs off the provided executor, so none of this
    needs a Postgres."""
    pytest.importorskip("asyncpg")
    from cairnq.store.postgres import PostgresStore

    return PostgresStore(FakeExecutor(listen=listen))


async def test_a_postgres_watch_is_live_once_listen_is_up_and_not_before():
    gate = asyncio.Event()

    async def listen(_channels, _on_notify, _on_close):
        await gate.wait()
        return lambda: None

    store = _store(listen)
    watch = store.task_done_watch("t1")
    await asyncio.sleep(0.01)
    assert watch.live is False  # still connecting
    gate.set()
    await wait_for(lambda: watch.live)
    watch.close()
    await store.close()


async def test_a_postgres_watch_is_never_live_on_an_executor_that_cannot_listen():
    store = _store()
    watch = store.task_done_watch("t1")
    await asyncio.sleep(0.02)
    assert watch.live is False
    watch.close()
    await store.close()


async def test_a_postgres_watch_stops_being_live_on_a_drop_and_rereads_once_it_is_back():
    dropped: list = []
    listens = 0

    async def listen(_channels, _on_notify, on_close):
        nonlocal listens
        listens += 1
        dropped.append(on_close)
        return lambda: None

    store = _store(listen)
    watch = store.task_done_watch("t1")
    await wait_for(lambda: watch.live)

    dropped[-1]()
    assert watch.live is False  # and asking starts the reconnect
    await wait_for(lambda: watch.live)
    assert listens == 2

    # Whatever finished while nothing was listening notified nobody. The first
    # wait after the gap must not sleep on the reconnected listener's word.
    started = time.monotonic()
    await watch.wait(5_000)
    assert time.monotonic() - started < 1
    watch.close()
    await store.close()
