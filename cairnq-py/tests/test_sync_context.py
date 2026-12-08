"""A sync handler can use its context.

A handler that is a plain function runs on a thread, and every method of
`TaskContext` is a coroutine on the worker's loop. Handed that context, a sync
handler could read its payload and nothing more: it could not report progress,
ask whether it was cancelled, or settle the tasks of a batch one by one.

It is handed a `SyncTaskContext` instead — the same names, with methods that
block the handler's thread while the loop does the work.
"""

from __future__ import annotations

import asyncio
import inspect
import threading
import time

import pytest

from cairnq import SyncTaskContext
from cairnq.context import TaskContext

from .helpers import all_terminal, wait_for


async def test_a_sync_handler_reports_progress_and_reads_what_an_async_one_reads(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    seen: dict = {}

    @worker.task("job")
    def job(ctx, payload):
        seen["type"] = type(ctx)
        seen["thread"] = threading.current_thread() is threading.main_thread()
        seen["read"] = (ctx.task_id, ctx.name, ctx.attempt, ctx.max_attempts, ctx.payload)
        reported = ctx.progress(0.5, "halfway")
        return {"progress": reported.progress, "message": reported.message}

    task = await client.submit("job", {"n": 7}, max_attempts=4)
    async with worker.background():
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    after = await client.get(task.id)
    assert after.status == "succeeded"
    assert after.result == {"progress": 0.5, "message": "halfway"}
    assert seen["type"] is SyncTaskContext
    assert seen["thread"] is False
    assert seen["read"] == (task.id, "job", 1, 4, {"n": 7})


async def test_a_sync_handler_can_ask_whether_it_was_canceled(backend):
    client = await backend.client()
    # A long lease: no heartbeat falls inside the test, so the answer can only
    # have come from the handler's own question.
    worker = backend.worker(poll_interval_ms=20, lease_ms=60_000)
    started = threading.Event()
    seen: dict = {}

    @worker.task("job")
    def job(ctx):
        started.set()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if ctx.canceled():
                break
            time.sleep(0.02)
        seen.update(cancel_requested=ctx.cancel_requested, aborted=ctx.aborted)

    task = await client.submit("job", {})
    async with worker.background():
        await wait_for(started.is_set)
        await client.cancel(task.id)
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    assert seen == {"cancel_requested": True, "aborted": True}
    assert (await client.get(task.id)).status == "canceled"


async def test_a_cancel_request_wakes_a_sync_handler_waiting_on_the_abort_event(backend):
    client = await backend.client()
    # A 300ms lease beats every 100ms; the handler asks nothing, so the
    # heartbeat is what tells it.
    worker = backend.worker(poll_interval_ms=20, lease_ms=300)
    started = threading.Event()
    seen: dict = {}

    @worker.task("job")
    def job(ctx):
        started.set()
        seen["woken"] = ctx.abort_event.wait(3.0)
        seen["cancel_requested"] = ctx.cancel_requested

    task = await client.submit("job", {})
    async with worker.background():
        await wait_for(started.is_set)
        await client.cancel(task.id)
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    assert seen == {"woken": True, "cancel_requested": True}
    assert (await client.get(task.id)).status == "canceled"


async def test_a_sync_batch_handler_settles_its_tasks_one_by_one(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=4)

    @worker.task("embed", batch=4)
    def embed(items):
        for item in items:
            if item.payload["n"] % 2:
                item.fail("odd is not embeddable", retryable=False)
            else:
                item.succeed({"n": item.payload["n"]})

    ids = [(await client.submit("embed", {"n": n})).id for n in range(4)]
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)

    tasks = [await client.get(i) for i in ids]
    assert [t.status for t in tasks] == ["succeeded", "failed", "succeeded", "failed"]
    assert [t.result for t in tasks if t.status == "succeeded"] == [{"n": 0}, {"n": 2}]
    assert all(t.attempt == 1 for t in tasks)


async def test_a_sync_handler_submits_a_child_and_waits_for_it(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=2)

    @worker.task("child")
    async def child(ctx, payload):
        return {"doubled": payload["n"] * 2}

    @worker.task("parent")
    def parent(ctx, payload):
        submitted = ctx.submit("child", {"n": payload["n"]})
        # `wait` is not spelled out on the sync context: it is reached through
        # the async one and comes back blocking like the rest.
        done = ctx.wait(submitted.id, timeout_ms=5_000, poll_ms=20)
        return {"child": submitted.id, "parent_id": submitted.parent_id, "got": done.result}

    task = await client.submit("parent", {"n": 21})
    async with worker.background():
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=8.0)

    after = await client.get(task.id)
    assert after.status == "succeeded"
    assert after.result["parent_id"] == task.id
    assert after.result["got"] == {"doubled": 42}


async def test_a_plain_function_that_returns_a_coroutine_still_awaits_its_context(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)

    async def work(ctx, payload):
        reported = await ctx.progress(0.25, "on the loop")
        return {"progress": reported.progress, "canceled": await ctx.canceled()}

    # Not a coroutine function, so it is dispatched as a sync handler — and the
    # coroutine it hands back is awaited on the loop, with the context it got.
    worker.task("job")(lambda ctx, payload: work(ctx, payload))

    task = await client.submit("job", {})
    async with worker.background():
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    after = await client.get(task.id)
    assert after.status == "succeeded"
    assert after.result == {"progress": 0.25, "canceled": False}


async def test_the_sync_context_has_every_public_member_and_none_of_them_is_a_coroutine(backend):
    client = await backend.client()
    await client.submit("job", {})
    (claimed,) = await client.store.claim(queues=["default"], worker_id="w1", lease_ms=5_000)
    ctx = TaskContext(client.store, claimed, "w1", 5_000)
    sync = SyncTaskContext(ctx, asyncio.get_running_loop())

    public = [name for name in dir(TaskContext) if not name.startswith("_")]
    assert public, "nothing to compare"
    for name in public:
        assert hasattr(sync, name), name
        if inspect.iscoroutinefunction(getattr(TaskContext, name)):
            assert callable(getattr(sync, name)), name
            assert not inspect.iscoroutinefunction(getattr(sync, name)), name
    with pytest.raises(AttributeError):
        sync._store  # the internals stay behind the async context


async def test_a_blocked_call_gives_up_when_the_loop_it_waits_on_closes(backend):
    client = await backend.client()
    await client.submit("job", {})
    (claimed,) = await client.store.claim(queues=["default"], worker_id="w1", lease_ms=5_000)
    ctx = TaskContext(client.store, claimed, "w1", 5_000)
    # A loop that accepts the call and never runs it, then closes: a worker that
    # went away while a handler thread was still talking to it.
    dead = asyncio.new_event_loop()
    sync = SyncTaskContext(ctx, dead)
    asyncio.get_running_loop().call_later(0.2, dead.close)

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="event loop"):
        await asyncio.to_thread(sync.canceled)
    assert time.monotonic() - started < 3.0
