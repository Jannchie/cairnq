"""A resource unit is held for as long as the handler holds the thing it stands
for — which, after `max_run_ms`, is longer than the call.

At the ceiling the worker abandons the attempt: it records `handler_timeout` and
gives the concurrency slot back. A sync handler's thread cannot be cancelled, so
if the unit came back with the slot, the next call on that resource would start
beside a thread still on the GPU, and "capacity 1 is mutual exclusion" would
hold only for handlers that never time out.

Mirrors cairnq-node/test/resource-held.test.ts.
"""

from __future__ import annotations

import asyncio
import threading
import time

from cairnq import Worker

from .helpers import all_terminal, wait_for


async def test_the_unit_is_kept_until_an_abandoned_thread_has_really_ended(client, db_path):
    worker = Worker.sqlite(
        db_path, poll_interval_ms=10, concurrency=4, max_run_ms=60, resources={"gpu": 1}
    )
    lock = threading.Lock()
    state = {"live": 0, "peak": 0}

    @worker.task("render", resource="gpu")
    def render(ctx):
        with lock:
            state["live"] += 1
            state["peak"] = max(state["peak"], state["live"])
        time.sleep(0.25)
        with lock:
            state["live"] -= 1

    ids = [(await client.submit("render", {}, max_attempts=1)).id for _ in range(3)]
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)

        async def idle() -> bool:
            return state["live"] == 0

        await wait_for(idle, timeout_s=5.0)

    assert state["peak"] == 1, f"gpu capacity is 1 but {state['peak']} threads held it at once"
    for task_id in ids:
        task = await client.get(task_id)
        assert task.status == "failed"
        assert task.error["code"] == "handler_timeout"


async def test_the_unit_is_kept_while_a_cancelled_async_handler_unwinds(client, db_path):
    """An async handler that hands work to a thread itself is only known to have
    ended when its coroutine returns. One that waits for its thread on the way
    out keeps the unit for exactly that long."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=10, concurrency=4, max_run_ms=60, resources={"gpu": 1}
    )
    lock = threading.Lock()
    state = {"live": 0, "peak": 0}

    def forward() -> None:
        with lock:
            state["live"] += 1
            state["peak"] = max(state["peak"], state["live"])
        time.sleep(0.25)
        with lock:
            state["live"] -= 1

    @worker.task("render", resource="gpu")
    async def render(ctx):
        work = asyncio.ensure_future(asyncio.to_thread(forward))
        try:
            await asyncio.shield(work)
        finally:
            # Cancelled or not, the GPU is busy until the thread is done.
            await work

    ids = [(await client.submit("render", {}, max_attempts=1)).id for _ in range(3)]
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)

        async def idle() -> bool:
            return state["live"] == 0

        await wait_for(idle, timeout_s=5.0)

    assert state["peak"] == 1, f"gpu capacity is 1 but {state['peak']} threads held it at once"


async def test_the_unit_is_kept_while_a_coroutine_a_sync_handler_returned_unwinds(client, db_path):
    """A handler wrapped by a decorator written as a plain function is a sync
    callable that returns a coroutine: the thread it is called on comes back
    at once, and everything the handler does happens after that, on the
    loop. Its unit is held until that has ended, not until the thread has."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=10, concurrency=4, max_run_ms=60, resources={"gpu": 1}
    )
    state = {"live": 0, "peak": 0}

    async def render(ctx):
        state["live"] += 1
        state["peak"] = max(state["peak"], state["live"])
        try:
            await asyncio.Event().wait()
        finally:
            # Still on the GPU while it winds down, as a handler waiting for
            # its own thread would be.
            await asyncio.sleep(0.25)
            state["live"] -= 1

    def plain_wrapper(ctx):  # not a coroutine function: dispatched to a thread
        return render(ctx)

    worker.task("render", resource="gpu")(plain_wrapper)

    ids = [(await client.submit("render", {}, max_attempts=1)).id for _ in range(3)]
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)

        async def idle() -> bool:
            return state["live"] == 0

        await wait_for(idle, timeout_s=5.0)

    assert state["peak"] == 1, f"gpu capacity is 1 but {state['peak']} handlers held it at once"


async def test_the_concurrency_slot_comes_back_without_waiting_for_the_thread(client, db_path):
    worker = Worker.sqlite(
        db_path, poll_interval_ms=10, concurrency=1, max_run_ms=60, resources={"gpu": 1}
    )
    hung = threading.Event()
    seen: dict = {}

    @worker.task("render", resource="gpu")
    def render(ctx):
        hung.set()
        time.sleep(0.6)
        hung.clear()

    @worker.task("quick")
    async def quick(ctx):
        seen["hung_when_quick_ran"] = hung.is_set()
        return {}

    stuck = await client.submit("render", {}, max_attempts=1)
    async with worker.background():

        async def is_hung() -> bool:
            return hung.is_set()

        await wait_for(is_hung, timeout_s=5.0)
        other = await client.submit("quick", {})
        await wait_for(lambda: all_terminal(client, [stuck.id, other.id]), timeout_s=5.0)

    # One slot, and the thread that had it was still going when `quick` ran.
    assert seen["hung_when_quick_ran"] is True


async def test_the_unit_is_refunded_at_once_when_the_handler_ends_with_its_call(client, db_path):
    worker = Worker.sqlite(
        db_path, poll_interval_ms=2_000, concurrency=2, resources={"gpu": 1}
    )

    @worker.task("render", resource="gpu")
    def render(ctx):
        time.sleep(0.02)
        return {}

    ids = [(await client.submit("render", {})).id for _ in range(4)]
    started = time.monotonic()
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)

    # Far below one poll interval per task: each refund wakes the next claim.
    assert time.monotonic() - started < 1.5
