"""Stopping a worker that still has handlers running.

`stop()` used to mean one thing — wait for them, however long — and a process
killed before that wait ended left its tasks `running` until their leases
expired, each charged an attempt it never got to finish. With a grace period the
worker instead gives back what it could not finish: the task returns to the
queue at once and the interrupted attempt is not counted.

The statement itself is pinned by the release_*.json conformance scenarios; what
is here is the worker around it. Mirrors cairnq-node/test/graceful-stop.test.ts.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from cairnq import CairnQ, LostLease, TaskContext, Worker

from .helpers import all_terminal, wait_for


@pytest.mark.parametrize("max_run_ms", [None, 60_000], ids=["unbounded", "max_run_ms"])
async def test_a_handler_that_outlasts_the_grace_period_has_its_task_released(
    backend, max_run_ms
):
    # With a run ceiling the handler is a task of its own, and cancelling the
    # call did not reach it: its task was given back, and it ran on after run()
    # had returned, with nothing left to stop it.
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, stop_grace_ms=100, max_run_ms=max_run_ms)
    seen: dict = {}
    started = asyncio.Event()

    @worker.task("job")
    async def job(ctx):
        seen["ctx"] = ctx
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            seen["cancelled"] = True
            raise

    # The release names the attempt it gives back: without it the statement
    # checks the worker id alone, which a later attempt under the same id passes.
    releases: list[dict] = []
    release = worker._store.release

    async def recording(*args, **kwargs):
        releases.append(kwargs)
        return await release(*args, **kwargs)

    worker._store.release = recording

    task = await client.submit("job", {}, max_attempts=1)
    async with worker.background():
        await asyncio.wait_for(started.wait(), 5)
        assert seen["ctx"].stopping is False
        stopped_at = time.monotonic()
    # background() stops the worker with its grace period and returns once the
    # task has been given back — not when the handler ends, which is never.
    assert time.monotonic() - stopped_at < 2

    released = await client.get(task.id)
    assert released.status == "queued"
    assert released.attempt == 0
    assert released.worker_id is None
    assert [r.get("attempt") for r in releases] == [1]

    # The abandoned handler is cut off like one that hit max_run_ms.
    ctx = seen["ctx"]
    assert ctx.stopping is True
    assert ctx.lost_lease is True
    assert seen.get("cancelled") is True
    with pytest.raises(LostLease):
        await ctx.progress(0.5)


@pytest.mark.parametrize("raises", [False, True])
async def test_abort_during_release_cannot_settle_the_task(
    backend: Any, monkeypatch: pytest.MonkeyPatch, *, raises: bool
) -> None:
    client = await backend.client()
    worker = backend.worker(stop_grace_ms=0)
    started = asyncio.Event()
    returned = asyncio.Event()
    release = worker._store.release

    async def slow_release(**kwargs: Any) -> Any:
        await asyncio.wait_for(returned.wait(), 2)
        await asyncio.sleep(0.1)
        return await release(**kwargs)

    monkeypatch.setattr(worker._store, "release", slow_release)

    @worker.task("job")
    async def job(ctx: TaskContext) -> str:
        started.set()
        await ctx.abort_event.wait()
        returned.set()
        if raises:
            raise RuntimeError("aborted")
        return "unfinished"

    task = await client.submit("job", {}, max_attempts=1)
    async with worker.background():
        await asyncio.wait_for(started.wait(), 5)
    row = await client.get(task.id)
    assert row.status == "queued"
    assert row.attempt == 0


async def test_a_released_task_reaches_the_next_worker_with_its_attempts_intact(backend):
    client = await backend.client()
    first = backend.worker(poll_interval_ms=20, stop_grace_ms=0)
    started = asyncio.Event()

    @first.task("job")
    async def hang(ctx):
        started.set()
        await asyncio.Event().wait()

    # One attempt only: the interrupted one must not be the one that counted.
    task = await client.submit("job", {}, max_attempts=1)
    async with first.background():
        await asyncio.wait_for(started.wait(), 5)

    second = backend.worker(poll_interval_ms=20)

    @second.task("job")
    async def job(ctx):
        return {"ok": True}

    async with second.background():
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    final = await client.get(task.id)
    assert final.status == "succeeded"
    assert final.attempt == 1


async def test_a_handler_that_heeds_stopping_finishes_inside_the_grace_period(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, stop_grace_ms=5_000)
    started = asyncio.Event()

    @worker.task("job")
    async def job(ctx):
        started.set()
        while not ctx.stopping:
            await asyncio.sleep(0.01)
        return {"stopped_early": True}

    task = await client.submit("job", {})
    async with worker.background():
        await asyncio.wait_for(started.wait(), 5)

    final = await client.get(task.id)
    assert final.status == "succeeded"
    assert final.result == {"stopped_early": True}


async def test_a_sync_handler_can_poll_stopping_from_its_thread(backend):
    """A thread cannot be cancelled, so `ctx.stopping` is the only way a sync
    handler learns the worker is going away. It is a plain attribute read."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, stop_grace_ms=5_000)
    started = asyncio.Event()
    loop = asyncio.get_running_loop()

    @worker.task("job")
    def job(ctx):
        loop.call_soon_threadsafe(started.set)
        while not ctx.stopping:
            time.sleep(0.01)
        return {"stopped_early": True}

    task = await client.submit("job", {})
    async with worker.background():
        await asyncio.wait_for(started.wait(), 5)

    final = await client.get(task.id)
    assert final.status == "succeeded"
    assert final.result == {"stopped_early": True}


async def test_stop_without_a_grace_period_waits_for_running_handlers(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    started = asyncio.Event()

    @worker.task("job")
    async def job(ctx):
        started.set()
        await asyncio.sleep(0.3)
        return {"done": True}

    task = await client.submit("job", {})
    async with worker.background():
        await asyncio.wait_for(started.wait(), 5)

    assert (await client.get(task.id)).status == "succeeded"


async def test_stop_takes_a_grace_period_and_a_later_stop_can_shorten_it(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    started = asyncio.Event()

    @worker.task("job")
    async def job(ctx):
        started.set()
        await asyncio.Event().wait()

    task = await client.submit("job", {})
    running = asyncio.ensure_future(worker.run())
    try:
        await asyncio.wait_for(started.wait(), 5)
        # No grace: this alone would wait for the handler forever.
        worker.stop()
        done, _ = await asyncio.wait({running}, timeout=0.15)
        assert not done
        worker.stop(grace_ms=0)
        await asyncio.wait_for(running, 5)
    finally:
        worker.stop(grace_ms=0)
        await asyncio.gather(running, return_exceptions=True)
        await worker.close()

    released = await client.get(task.id)
    assert released.status == "queued"
    assert released.attempt == 0


async def test_only_what_a_batch_handler_had_not_settled_is_released(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, stop_grace_ms=50)
    settled_one = asyncio.Event()

    @worker.task("embed", batch=4)
    async def embed(items):
        await items[0].succeed({"first": True})
        settled_one.set()
        await asyncio.Event().wait()

    ids = [(await client.submit("embed", {"i": i})).id for i in range(3)]
    async with worker.background():
        await asyncio.wait_for(settled_one.wait(), 5)
        done = [t.id for t in await client.list(status="succeeded")]
        assert len(done) == 1

    for task_id in ids:
        task = await client.get(task_id)
        if task_id == done[0]:
            assert task.status == "succeeded"
        else:
            assert task.status == "queued"
            assert task.attempt == 0


async def test_a_released_task_with_a_cancel_requested_ends_canceled(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, stop_grace_ms=50)
    started = asyncio.Event()

    @worker.task("job")
    async def job(ctx):
        started.set()
        await asyncio.Event().wait()

    task = await client.submit("job", {})
    async with worker.background():
        await asyncio.wait_for(started.wait(), 5)
        await client.cancel(task.id)

    assert (await client.get(task.id)).status == "canceled"


@pytest.mark.parametrize("dispatched_calls_get_to_run", [False, True])
async def test_a_task_claimed_as_the_grace_ends_is_released_unstarted(
    backend, dispatched_calls_get_to_run
):
    # The stop lands while the claim is in flight and its grace period is
    # already over when the claim returns. The task was claimed, so it has
    # to be given back — and its handler must not run for a task that is.
    # Twice: with the worker abandoning the calls before they have run at
    # all, and with the loop turning first, as it does when anything is
    # awaited between the last claim and the wait for the calls.
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, lease_ms=60_000)
    started: list[str] = []

    @worker.task("job")
    async def job(ctx):
        started.append(ctx.task_id)
        await asyncio.Event().wait()

    claim = worker._store.claim_session

    async def claim_then_stop(**kwargs):
        claimed = await claim(**kwargs)
        if claimed:
            worker.stop(grace_ms=0)
        return claimed

    worker._store.claim_session = claim_then_stop
    if dispatched_calls_get_to_run:
        drain = worker._drain

        async def drain_after_a_turn(running):
            for _ in range(3):
                await asyncio.sleep(0)
            await drain(running)

        worker._drain = drain_after_a_turn
    ids = [(await client.submit("job", {}, max_attempts=1)).id for _ in range(2)]
    await asyncio.wait_for(worker.run(concurrency=2), 5)

    assert started == []
    for task_id in ids:
        task = await client.get(task_id)
        assert task.status == "queued"
        assert task.attempt == 0
        assert task.worker_id is None


def test_serve_finishes_async_cleanup_before_closing_its_loop(tmp_path: Path) -> None:
    path = str(tmp_path / "serve.db")
    worker = Worker.sqlite(path, stop_grace_ms=0)
    cleaned = False

    async def seed() -> str:
        async with CairnQ.sqlite(path) as client:
            return (await client.submit("job", {})).id

    task_id = asyncio.run(seed())

    @worker.task("job")
    async def job(ctx: TaskContext) -> None:
        nonlocal cleaned
        try:
            worker.stop()
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0.05)
            async with CairnQ.sqlite(path) as client:
                task = await client.get(task_id)
                cleaned = ctx.lost_lease and task is not None and task.status == "queued"

    worker.serve()
    assert cleaned


async def test_grace_does_not_wait_for_handler_cleanup(backend: Any) -> None:
    client = await backend.client()
    worker = backend.worker()
    started = asyncio.Event()
    cleaning = asyncio.Event()
    finish = asyncio.Event()
    ended = asyncio.Event()

    @worker.task("job")
    async def job(ctx: TaskContext) -> None:
        started.set()
        try:
            await finish.wait()
        finally:
            cleaning.set()
            await finish.wait()
            ended.set()

    task = await client.submit("job", {})
    run = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(started.wait(), 5)
        worker.stop(grace_ms=0)
        await asyncio.wait_for(cleaning.wait(), 5)
        done, _ = await asyncio.wait({run}, timeout=1)
        assert run in done
        assert (await client.get(task.id)).status == "queued"
    finally:
        finish.set()
        worker.stop(grace_ms=0)
        await run
        await worker.close()
    await asyncio.wait_for(ended.wait(), 2)


async def test_cancelling_the_run_still_reaches_its_handlers(backend):
    # Waiting for the calls with a grace period in mind must not change what
    # cancelling the worker does: the first cancel ends the loop and waits,
    # the second reaches the handlers, and run() returns once they are done.
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, lease_ms=60_000)
    started = asyncio.Event()
    ended = asyncio.Event()

    @worker.task("job")
    async def job(ctx):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            ended.set()

    await client.submit("job", {})
    run = asyncio.ensure_future(worker.run())
    await asyncio.wait_for(started.wait(), 5)
    run.cancel()
    await asyncio.sleep(0.05)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run, 5)
    await asyncio.wait_for(ended.wait(), 2)


async def test_a_stopped_worker_refuses_to_run_again(backend):
    await backend.client()
    worker = backend.worker(poll_interval_ms=20)

    @worker.task("job")
    async def job(ctx):
        return {}

    async with worker.background():
        pass

    with pytest.raises(RuntimeError, match="stopped"):
        await worker.run()
    with pytest.raises(RuntimeError, match="stopped"):
        async with worker.background():
            pass


def test_a_negative_stop_grace_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="stop_grace_ms"):
        Worker.sqlite(str(tmp_path / "t.db"), stop_grace_ms=-1)
