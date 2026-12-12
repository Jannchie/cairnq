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


async def test_a_sync_handler_running_a_loop_of_its_own_still_awaits_its_context(backend):
    # `asyncio.run` inside a plain function: async code on the handler's
    # thread, on a loop that is not the worker's. It awaits the context, as
    # it did when a sync handler was handed the async one — a method that
    # blocked and returned the task there raised "'Task' object can't be
    # awaited".
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)

    async def work(ctx):
        reported = await ctx.progress(0.25, "on its own loop")
        return {"progress": reported.progress, "canceled": await ctx.canceled()}

    @worker.task("job")
    def job(ctx):
        return asyncio.run(work(ctx))

    task = await client.submit("job", {})
    async with worker.background():
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    after = await client.get(task.id)
    assert after.error is None
    assert after.result == {"progress": 0.25, "canceled": False}


async def test_a_coroutine_a_plain_function_returned_waits_on_abort_without_stopping_the_loop(
    backend,
):
    # That coroutine runs on the worker's loop. A threading.Event waited on
    # there blocks the loop for good: the heartbeat that would set it never
    # runs, and every other task of the worker stops with it.
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, lease_ms=600)
    seen: dict = {}

    async def work(ctx):
        event = ctx.abort_event
        seen["event"] = type(event)
        # Waited on only if it can be: the wrong kind would stop the loop,
        # and this test with it, where it should fail.
        if isinstance(event, asyncio.Event):
            await asyncio.wait_for(event.wait(), 5)
        seen["cancel_requested"] = ctx.cancel_requested

    worker.task("job")(lambda ctx: work(ctx))

    task = await client.submit("job", {})
    async with worker.background():

        async def running() -> bool:
            return (await client.get(task.id)).status == "running"

        await wait_for(running, timeout_s=5.0)
        await client.cancel(task.id)
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    assert seen == {"event": asyncio.Event, "cancel_requested": True}
    assert (await client.get(task.id)).status == "canceled"


def test_a_call_that_finished_as_its_wait_gave_up_returns_its_result(monkeypatch):
    # The blocked thread looks up every half second. A call that completes
    # between that wait timing out and the check that follows is done, and
    # was read as a call that had itself timed out.
    import concurrent.futures

    class _Late(concurrent.futures.Future):
        gave_up = False

        def result(self, timeout=None):
            if timeout is not None and not self.gave_up:
                self.gave_up = True
                raise concurrent.futures.TimeoutError
            return super().result(timeout)

    late = _Late()
    late.set_result("done")

    def submit(coro, loop):
        coro.close()
        return late

    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit)

    class _Ctx:
        def _on_abort(self, hook):
            pass

        async def heartbeat(self):
            return "unused"

    sync = SyncTaskContext(_Ctx(), object())  # type: ignore[arg-type]
    assert sync.heartbeat() == "done"
    assert late.gave_up


@pytest.mark.parametrize("own_loop", [False, True], ids=["thread", "own-loop"])
def test_a_call_that_finished_as_its_loop_closed_returns_its_result(monkeypatch, own_loop):
    # The call ran — a succeed() that is in the database — and the worker's
    # loop closed right behind it, before the waiting side had looked again.
    # It was told the loop closed before the call could run.
    import concurrent.futures

    from cairnq import sync_context

    future: concurrent.futures.Future = concurrent.futures.Future()

    class _ClosesBehindTheCall:
        def is_closed(self):
            if not future.done():
                future.set_result("done")
            return True

    def submit(coro, loop):
        coro.close()
        return future

    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit)
    monkeypatch.setattr(sync_context, "_LOOP_CHECK_S", 0.01)

    class _Ctx:
        def _on_abort(self, hook):
            pass

        async def heartbeat(self):
            return "unused"

    sync = SyncTaskContext(_Ctx(), _ClosesBehindTheCall())  # type: ignore[arg-type]
    if own_loop:

        async def work():
            return await asyncio.wait_for(sync.heartbeat(), 3)

        assert asyncio.run(work()) == "done"
    else:
        assert sync.heartbeat() == "done"


def test_a_call_cancelled_as_its_wait_gave_up_reads_as_the_loop_shutting_down(monkeypatch):
    # The same instant, the other outcome: the loop cancelled the call on its
    # way down. Reading its result there raised the future's CancelledError
    # out of the handler's thread, which says the worker cancelled the call.
    import concurrent.futures

    class _Late(concurrent.futures.Future):
        gave_up = False

        def result(self, timeout=None):
            if timeout is not None and not self.gave_up:
                self.gave_up = True
                raise concurrent.futures.TimeoutError
            return super().result(timeout)

    late = _Late()
    late.cancel()

    def submit(coro, loop):
        coro.close()
        return late

    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit)

    class _Ctx:
        def _on_abort(self, hook):
            pass

        async def heartbeat(self):
            return "unused"

    sync = SyncTaskContext(_Ctx(), object())  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="shut down"):
        sync.heartbeat()


def test_a_call_awaited_on_the_handlers_own_loop_reads_a_cancel_as_the_loop_shutting_down(
    monkeypatch,
):
    # The handler runs a loop of its own and awaits the call from there. The
    # worker's loop cancelling it on the way down reached that coroutine as a
    # CancelledError — its own task cancelled, as far as it could tell.
    import concurrent.futures

    submitted: concurrent.futures.Future = concurrent.futures.Future()

    def submit(coro, loop):
        coro.close()
        return submitted

    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit)

    class _Ctx:
        def _on_abort(self, hook):
            pass

        async def heartbeat(self):
            return "unused"

    sync = SyncTaskContext(_Ctx(), object())  # type: ignore[arg-type]

    async def work():
        pending = sync.heartbeat()
        asyncio.get_running_loop().call_later(0.05, submitted.cancel)
        await pending

    with pytest.raises(RuntimeError, match="shut down"):
        asyncio.run(work())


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


async def test_a_call_awaited_on_the_handlers_own_loop_gives_up_when_the_workers_loop_closes(
    backend,
):
    client = await backend.client()
    await client.submit("job", {})
    (claimed,) = await client.store.claim(queues=["default"], worker_id="w1", lease_ms=5_000)
    ctx = TaskContext(client.store, claimed, "w1", 5_000)
    # The same dead loop, asked from a loop of the handler's own: awaiting the
    # call there had no look at the loop it was waiting on, and never returned.
    dead = asyncio.new_event_loop()
    sync = SyncTaskContext(ctx, dead)
    asyncio.get_running_loop().call_later(0.2, dead.close)

    def handler():
        async def work():
            # Bounded, so that a call that never returns fails here rather
            # than holding the thread, and the interpreter, for good.
            return await asyncio.wait_for(sync.canceled(), 3)

        return asyncio.run(work())

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="event loop"):
        await asyncio.to_thread(handler)
    assert time.monotonic() - started < 2.5
