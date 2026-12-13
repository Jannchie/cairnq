"""A cancel request reaches the handler as a signal, not only as an answer to a
question it has to keep asking.

The worker already learns of a cancel on every heartbeat — the flag rides back on
the write that renews the lease. What was missing is the last step: telling the
handler. Nothing fired on a cancel, so a handler awaiting something long found
out only when that something ended.

The Node twin (test/cancel-signal.test.ts) asserts the same behaviors.
"""

from __future__ import annotations

import asyncio

from cairnq.context import TaskContext

from .helpers import all_terminal, wait_for


async def _claim_context(client) -> TaskContext:
    (claimed,) = await client.store.claim(queues=["default"], worker_id="w1", lease_ms=5_000)
    return TaskContext(client.store, claimed, "w1", 5_000)


async def test_the_abort_event_is_set_when_a_cancel_is_requested_while_the_handler_runs(backend):
    client = await backend.client()
    # A 300ms lease beats every 100ms: the handler asks nothing and writes
    # nothing, so the heartbeat is the only way it can find out.
    worker = backend.worker(poll_interval_ms=20, lease_ms=300)
    started = asyncio.Event()
    seen: dict = {}

    @worker.task("job")
    async def job(ctx):
        started.set()
        try:
            await asyncio.wait_for(ctx.abort_event.wait(), timeout=3.0)
            seen["woken"] = True
        except asyncio.TimeoutError:
            seen["woken"] = False
        seen.update(
            cancel_requested=ctx.cancel_requested, aborted=ctx.aborted, lost_lease=ctx.lost_lease
        )
        return {"finished": "anyway"}

    task = await client.submit("job", {})
    async with worker.background():
        await wait_for(started.is_set)
        await client.cancel(task.id)
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    assert seen == {"woken": True, "cancel_requested": True, "aborted": True, "lost_lease": False}
    after = await client.get(task.id)
    assert after.status == "canceled"
    assert after.result is None


async def test_the_first_read_or_write_that_sees_the_request_turns_the_flag_and_sets_the_event(
    backend,
):
    client = await backend.client()
    first = await client.submit("job", {})
    asked = await _claim_context(client)
    assert asked.cancel_requested is False
    assert asked.aborted is False
    assert await asked.canceled() is False

    await client.cancel(first.id)
    # Known only to the database until something looks.
    assert asked.cancel_requested is False
    assert await asked.canceled() is True
    assert asked.cancel_requested is True
    assert asked.abort_event.is_set()

    second = await client.submit("job", {})
    wrote = await _claim_context(client)
    await client.cancel(second.id)
    await wrote.progress(0.5)
    assert wrote.cancel_requested is True
    assert wrote.aborted is True
    assert wrote.lost_lease is False


async def test_a_lost_lease_aborts_too_and_the_two_flags_say_which(backend):
    client = await backend.client()
    await client.submit("job", {})
    ctx = await _claim_context(client)

    ctx._mark_lease_lost()

    assert ctx.aborted is True
    assert ctx.abort_event.is_set()
    assert ctx.lost_lease is True
    assert ctx.cancel_requested is False


async def test_the_deprecated_lease_lost_event_still_means_the_lease_alone(backend):
    client = await backend.client()
    task = await client.submit("job", {})
    ctx = await _claim_context(client)

    await client.cancel(task.id)
    assert await ctx.canceled() is True
    assert ctx.abort_event.is_set()
    assert not ctx.lease_lost.is_set()

    ctx._mark_lease_lost()
    assert ctx.lease_lost.is_set()
