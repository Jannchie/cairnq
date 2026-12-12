"""Who is there to run a task.

A queued task looks the same with no worker handling its name as with every such
worker busy. Workers therefore report themselves — the queues they claim from,
the names they handle — and three things read that:

- `list_workers()`: the workers running right now;
- `has_worker(name, queue=...)`: whether one of them would run a given task;
- `TaskTimeout.served_by`, and the message built from it: a wait that timed out
  on a queued task says which of the two it was.

The statements themselves — what a report writes, when it lapses, what the sweep
removes — are pinned for both SDKs by the conformance scenarios
(worker_presence*.json). What is here is the worker's own beat and the client's
errors.

Mirrors cairnq-node/test/worker-presence.test.ts.
"""

from __future__ import annotations

import asyncio

import pytest

from cairnq import TaskTimeout, WorkerInfo

from .helpers import wait_for


async def _listed(client, worker) -> WorkerInfo:
    """Wait until `worker` is listed, and return its entry."""

    async def find() -> WorkerInfo | None:
        for info in await client.list_workers():
            if info.worker_id == worker.worker_id:
                return info
        return None

    async def there() -> bool:
        return await find() is not None

    await wait_for(there)
    info = await find()
    assert info is not None, "the worker never reported itself"
    return info


async def test_a_worker_is_listed_while_it_runs_and_delisted_when_it_stops(backend):
    client = await backend.client()
    worker = backend.worker(queues=["q1", "q2"], poll_interval_ms=20)

    @worker.task("a")
    async def a(ctx):
        return {}

    @worker.task("b")
    async def b(ctx):
        return {}

    assert await client.list_workers() == []
    assert await client.has_worker("a") is False

    async with worker.background():
        info = await _listed(client, worker)
        assert info.queues == ["q1", "q2"]
        assert sorted(info.names) == ["a", "b"]
        assert info.alive_until_ms > info.heartbeat_at_ms
        assert info.heartbeat_at_ms >= info.started_at_ms

        assert await client.has_worker("a") is True
        assert await client.has_worker("b", queue="q2") is True
        assert await client.has_worker("a", queue="elsewhere") is False
        assert await client.has_worker("c") is False

    # Stopped cleanly: gone at once, not after its last report runs out.
    assert await client.list_workers() == []
    assert await client.has_worker("a") is False


async def test_a_worker_is_listed_before_it_claims_its_first_task(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    seen: list[bool] = []

    @worker.task("job")
    async def job(ctx):
        seen.append(await client.has_worker("job"))
        return {}

    async with worker.background():
        await client.call("job", {}, timeout_ms=5_000)

    assert seen == [True]


async def test_a_worker_keeps_reporting_on_its_interval(backend):
    client = await backend.client()
    # An interval long enough that a busy machine does not let a report lapse
    # between two beats: the worker would be listed anew, with a new start.
    worker = backend.worker(poll_interval_ms=20, presence_interval_ms=200)

    @worker.task("job")
    async def job(ctx):
        return {}

    async with worker.background():
        first = await _listed(client, worker)
        # A report stands for three intervals.
        assert first.alive_until_ms - first.heartbeat_at_ms == 600

        async def renewed() -> bool:
            return (await _listed(client, worker)).heartbeat_at_ms > first.heartbeat_at_ms

        await wait_for(renewed)
        later = await _listed(client, worker)
        assert later.started_at_ms == first.started_at_ms
        assert later.alive_until_ms > first.alive_until_ms


async def test_a_handler_registered_after_start_is_reported(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, presence_interval_ms=40)

    @worker.task("early")
    async def early(ctx):
        return {}

    async with worker.background():
        await _listed(client, worker)
        assert await client.has_worker("late") is False

        @worker.task("late")
        async def late(ctx):
            return {}

        await wait_for(lambda: client.has_worker("late"))
        assert await client.has_worker("late") is True


async def test_a_dead_worker_stops_being_listed_and_a_running_one_removes_its_row(backend):
    client = await backend.client()
    # A worker that died without saying so: one report, then nothing.
    await client.store.worker_beat(
        worker_id="died", queues=["default"], names=["job"], ttl_ms=80
    )
    assert await client.has_worker("job") is True
    await asyncio.sleep(0.25)
    assert await client.has_worker("job") is False
    assert await client.list_workers() == []

    worker = backend.worker(poll_interval_ms=20)

    @worker.task("other")
    async def other(ctx):
        return {}

    async with worker.background():
        await _listed(client, worker)
        # Its own report swept the lapsed row: nothing is left to remove.
        assert await client.store.worker_gone() == []


async def test_a_cancelled_run_stops_reporting_while_its_caller_lives_on(backend):
    # The run is cancelled, but the task that awaited it carries on — a
    # timeout around `run()`, a supervisor that catches the cancellation.
    # The worker no longer runs, so it must stop being reported.
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, presence_interval_ms=30)

    @worker.task("job")
    async def job(ctx):
        return {}

    cancelled = asyncio.Event()

    async def supervised() -> None:
        # The same task before and after, whichever way `wait_for` runs its
        # argument on this Python.
        try:
            await worker.run()
        except asyncio.CancelledError:
            cancelled.set()
        await asyncio.sleep(5)

    supervisor = asyncio.ensure_future(supervised())
    try:
        # Listed first: a run cancelled before its first report proves nothing.
        await _listed(client, worker)
        supervisor.cancel()
        await asyncio.wait_for(cancelled.wait(), 5)
        # Three missed reports (90 ms) and the row has lapsed; a beat that
        # outlived the run would keep renewing it.
        await asyncio.sleep(0.4)
        assert await client.has_worker("job") is False
        assert await client.list_workers() == []
    finally:
        supervisor.cancel()
        await asyncio.gather(supervisor, return_exceptions=True)
        await worker.close()


async def test_a_run_that_fails_is_delisted_at_once(backend):
    # Failed, not cancelled: it can still write, so it takes its row away as
    # a clean stop does instead of leaving it to lapse.
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, presence_interval_ms=60_000)

    @worker.task("job")
    async def job(ctx):
        return {}

    async def broken(*args, **kwargs):
        await _listed(client, worker)
        raise RuntimeError("boom")

    worker._idle = broken
    try:
        with pytest.raises(RuntimeError, match="boom"):
            await worker.run()
        assert await client.list_workers() == []
    finally:
        await worker.close()


async def test_presence_interval_0_is_not_listed_and_runs_tasks_all_the_same(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, presence_interval_ms=0)
    listed_during_run: list[int] = []

    @worker.task("job")
    async def job(ctx):
        listed_during_run.append(len(await client.list_workers()))
        return {"ok": True}

    async with worker.background():
        assert await client.call("job", {}, timeout_ms=5_000) == {"ok": True}

    assert listed_during_run == [0]


async def test_a_negative_presence_interval_is_refused(backend):
    with pytest.raises(ValueError, match="presence_interval_ms"):
        backend.worker(presence_interval_ms=-1)


async def test_a_failed_report_goes_to_on_error_and_loses_no_task(backend):
    client = await backend.client()
    reported: list[tuple[BaseException, str]] = []
    worker = backend.worker(
        poll_interval_ms=20,
        presence_interval_ms=30,
        on_error=lambda exc, info: reported.append((exc, info["phase"])),
    )

    @worker.task("job")
    async def job(ctx):
        return {"ok": True}

    async def no_room(**_):
        raise RuntimeError("no room for the report")

    worker._store.worker_beat = no_room  # type: ignore[method-assign]

    async with worker.background():
        assert await client.call("job", {}, timeout_ms=5_000) == {"ok": True}
        await wait_for(lambda: len(reported) >= 2)

    assert len(reported) >= 2
    assert all(phase == "presence" for _, phase in reported)
    assert "no room for the report" in str(reported[0][0])
    assert await client.list_workers() == []


async def test_a_timeout_says_nobody_is_there_when_no_worker_handles_the_task(backend):
    client = await backend.client()
    task = await client.submit("job", {})

    with pytest.raises(TaskTimeout) as timeout:
        await client.wait(task.id, timeout_ms=80, poll_ms=20)

    assert timeout.value.served_by == 0
    message = str(timeout.value)
    assert "never claimed by a worker" in message
    assert "no running worker reports a handler for 'job' on queue 'default'" in message


async def test_a_worker_on_another_queue_or_without_the_handler_does_not_count(backend):
    client = await backend.client()
    elsewhere = backend.worker(queues=["elsewhere"], poll_interval_ms=20)

    @elsewhere.task("job")
    async def job(ctx):
        return {}

    other = backend.worker(poll_interval_ms=20)

    @other.task("something-else")
    async def something_else(ctx):
        return {}

    async with elsewhere.background(), other.background():
        await _listed(client, elsewhere)
        await _listed(client, other)
        task = await client.submit("job", {})
        with pytest.raises(TaskTimeout) as timeout:
            await client.wait(task.id, timeout_ms=80, poll_ms=20)

    assert timeout.value.served_by == 0


async def test_a_timeout_says_the_workers_are_busy_when_one_handles_the_name(backend):
    client = await backend.client()
    gate = asyncio.Event()
    worker = backend.worker(concurrency=1, poll_interval_ms=20)

    @worker.task("job")
    async def job(ctx):
        await gate.wait()
        return {}

    async with worker.background():
        first = await client.submit("job", {})

        async def running() -> bool:
            return (await client.get(first.id)).status == "running"

        await wait_for(running)
        behind = await client.submit("job", {})

        with pytest.raises(TaskTimeout) as timeout:
            await client.wait(behind.id, timeout_ms=80, poll_ms=20)
        assert timeout.value.served_by == 1
        message = str(timeout.value)
        assert "1 running worker(s) report a handler for 'job' on queue 'default'" in message
        assert "busy" in message

        # A task that is running was claimed: there is nothing to explain.
        with pytest.raises(TaskTimeout) as still_running:
            await client.wait(first.id, timeout_ms=80, poll_ms=20)
        assert still_running.value.served_by is None
        assert "still running" in str(still_running.value)

        gate.set()
        await client.wait(behind.id, timeout_ms=5_000)


async def test_a_timeout_from_call_and_from_a_wait_by_key_is_explained_too(backend):
    client = await backend.client()

    with pytest.raises(TaskTimeout) as called:
        await client.call("job", {}, timeout_ms=80, poll_ms=20)
    assert called.value.served_by == 0

    await client.submit("job", {}, key="k")
    with pytest.raises(TaskTimeout) as keyed:
        await client.wait_by_key("k", timeout_ms=80, poll_ms=20)
    assert keyed.value.served_by == 0
    message = str(keyed.value)
    assert "key k did not finish" in message
    assert "no running worker reports a handler for 'job'" in message


async def test_a_timeout_a_handler_gets_from_waiting_on_a_child_is_explained(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    served_by: list[int | None] = []

    @worker.task("parent")
    async def parent(ctx):
        child = await ctx.submit("orphan", {})
        try:
            await ctx.wait(child.id, timeout_ms=80, poll_ms=20)
        except TaskTimeout as timeout:
            served_by.append(timeout.served_by)
        return {}

    async with worker.background():
        await client.call("parent", {}, timeout_ms=5_000)

    assert served_by == [0]


async def test_a_failed_lookup_leaves_the_timeout_a_task_timeout(backend):
    client = await backend.client()
    task = await client.submit("job", {})

    async def failing():
        raise RuntimeError("the lookup failed")

    client.store.list_workers = failing  # type: ignore[method-assign]

    with pytest.raises(TaskTimeout) as timeout:
        await client.wait(task.id, timeout_ms=80, poll_ms=20)

    assert timeout.value.served_by is None
    assert "is a worker running with a handler for 'job'" in str(timeout.value)
