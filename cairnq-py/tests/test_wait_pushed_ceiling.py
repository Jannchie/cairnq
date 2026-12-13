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


class _Pushing(FakeExecutor):
    """An executor that accepts a subscription when `listens`. `delivers` is
    whether a notification sent through it reaches the listener — a pooler in
    transaction mode accepts the LISTEN and delivers nothing."""

    def __init__(
        self, *, listens: bool = True, delivers: bool = True, gate=None, proof_gate=None
    ):
        super().__init__(listen=self._listen if listens else None)
        self.delivers = delivers
        self.gate = gate
        #: Held open, the proof's query does not come back.
        self.proof_gate = proof_gate
        self.listened = 0
        self.sent: list[str] = []
        #: The channel each proof went out on, parallel to `sent`.
        self.channels: list[str] = []
        #: What the last subscription asked to hear.
        self.subscribed: list[str] = []
        self.drop = lambda: None
        self._notify = None

    def deliver(self, channel: str, payload: str | None = None) -> None:
        """Hand the listener a notification, as the server would."""
        if self._notify is not None:
            self._notify(channel, payload)

    async def _listen(self, channels, on_notify, on_close):
        self.listened += 1
        self.subscribed = list(channels)
        if self.gate is not None:
            await self.gate.wait()
        self._notify = on_notify
        self.drop = on_close
        return lambda: None

    async def query(self, text: str, values=()) -> list:
        if "pg_notify" in text:
            channel, payload = values
            self.sent.append(payload)
            self.channels.append(channel)
            if self.proof_gate is not None:
                await self.proof_gate.wait()
            if self.delivers and self._notify is not None:
                self._notify(channel, payload)
            return []
        return await super().query(text, values)


def _store(executor):
    """A PostgresStore over `executor`. The listener policy runs off the provided
    executor, so none of this needs a Postgres."""
    pytest.importorskip("asyncpg")
    from cairnq.store.postgres import PostgresStore

    return PostgresStore(executor)


async def test_a_postgres_watch_is_live_once_its_listener_handed_back_a_notification():
    gate = asyncio.Event()
    executor = _Pushing(gate=gate)
    store = _store(executor)
    watch = store.task_done_watch("t1")
    await wait_for(lambda: executor.listened == 1)
    assert watch.live is False  # still connecting
    gate.set()
    await wait_for(lambda: watch.live)
    assert watch.live is True
    # The proof went out through the executor, not on the listener's connection.
    assert len(executor.sent) == 1
    watch.close()
    await store.close()


async def test_a_postgres_watch_is_never_live_behind_a_listener_that_delivers_nothing():
    """LISTEN succeeding is not the push working. Trusted on that alone, every
    wait by id behind such a pooler would be up to 5s late instead of 500ms."""
    executor = _Pushing(delivers=False)
    store = _store(executor)
    watch = store.task_done_watch("t1")
    await wait_for(lambda: len(executor.sent) == 1)
    await asyncio.sleep(0.02)
    assert len(executor.sent) == 1
    assert watch.live is False
    watch.close()
    await store.close()


async def test_a_postgres_watch_is_never_live_on_an_executor_that_cannot_listen():
    store = _store(_Pushing(listens=False))
    watch = store.task_done_watch("t1")
    await asyncio.sleep(0.02)
    assert watch.live is False
    watch.close()
    await store.close()


async def test_a_postgres_watch_stops_being_live_on_a_drop_and_rereads_once_it_is_back():
    executor = _Pushing()
    store = _store(executor)
    watch = store.task_done_watch("t1")
    await wait_for(lambda: watch.live)
    assert watch.live is True

    executor.drop()
    assert watch.live is False  # and asking starts the reconnect
    await wait_for(lambda: watch.live)
    assert watch.live is True
    assert executor.listened == 2
    assert len(executor.sent) == 2  # a new listener proves itself again

    # Whatever finished while nothing was listening notified nobody. The first
    # wait after the gap must not sleep on the reconnected listener's word.
    started = time.monotonic()
    await watch.wait(5_000)
    assert time.monotonic() - started < 1
    watch.close()
    await store.close()


async def test_a_dropped_listener_reconnects_while_its_proof_is_still_out():
    """The proof is a query on the pool. With every connection busy it can wait
    a long time, and the listener that drops meanwhile must not have to wait
    for it before it may reconnect."""
    answer = asyncio.Event()
    executor = _Pushing(proof_gate=answer)
    store = _store(executor)
    watch = store.task_done_watch("t1")

    await wait_for(lambda: len(executor.sent) == 1)
    assert watch.live is False  # subscribed, not proven

    executor.drop()
    assert watch.live is False  # and asking starts the reconnect
    await wait_for(lambda: executor.listened == 2, timeout_s=1.0)
    assert executor.listened == 2

    # What the first listener was sent proves nothing about the second, even
    # when it turns up on the second's connection.
    await wait_for(lambda: len(executor.sent) == 2, timeout_s=1.0)
    executor.deliver(executor.channels[0], executor.sent[0])
    assert watch.live is False

    answer.set()
    await wait_for(lambda: watch.live, timeout_s=1.0)
    assert watch.live is True
    watch.close()
    await store.close()


async def test_a_postgres_store_proves_itself_on_a_channel_of_its_own():
    """Everything on cairnq_done is a task id to whoever listens there — other
    stores, older SDKs, a consumer's own LISTEN. A probe sent on it reached all
    of them as the id of a task that does not exist."""
    executor = _Pushing()
    store = _store(executor)
    watch = store.task_done_watch("t1")
    await wait_for(lambda: watch.live)
    assert executor.channels == ["cairnq_probe"]
    assert "cairnq_probe" in executor.subscribed
    assert "cairnq_done" in executor.subscribed
    watch.close()
    await store.close()


async def test_closing_a_store_ends_a_proof_that_is_still_out():
    """The proof is a task of its own, so that a listener need not wait for it.
    A store closed with it pending must not leave it behind, to run its query
    on an executor that has been closed."""
    executor = _Pushing(proof_gate=asyncio.Event())  # never answered
    store = _store(executor)
    watch = store.task_done_watch("t1")
    await wait_for(lambda: len(executor.sent) == 1)
    assert len(executor.sent) == 1

    watch.close()
    await store.close()
    await asyncio.sleep(0)
    pending = [
        task
        for task in asyncio.all_tasks()
        if not task.done() and "_prove_push" in repr(task.get_coro())
    ]
    assert pending == []


async def test_a_watch_that_does_not_say_whether_it_is_pushed_reads_as_not_pushed(client):
    """A store written before `live` existed hands back a watch without it. The
    wait must run on the unpushed schedule rather than fail on the attribute."""
    naps: list[int] = []

    class Silent:
        async def wait(self, timeout_ms: int) -> None:
            naps.append(timeout_ms)
            if len(naps) == len(UNPUSHED):
                await succeed_next(client)
            assert len(naps) <= len(UNPUSHED) + 3, "the wait outlived its task"

        def close(self) -> None:
            pass

    store = client.store
    real_watch = store.task_done_watch
    store.task_done_watch = lambda task_id: Silent()
    try:
        await wait_by_id(client)()
    finally:
        store.task_done_watch = real_watch
    assert naps == UNPUSHED


async def test_a_real_store_is_live_on_postgres_once_proven_and_never_on_sqlite(backend):
    """The one part a fake executor cannot stand in for: that a notification
    sent from the pool does come back on the listener's own connection."""
    client = await backend.client()
    watch = client.store.task_done_watch("no-such-task")
    pushes = backend.name == "postgres"
    await wait_for(lambda: watch.live, timeout_s=5.0 if pushes else 0.05)
    assert watch.live is pushes
    watch.close()
