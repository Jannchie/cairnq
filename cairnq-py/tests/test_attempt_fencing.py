"""Attempt fencing: a write belongs to the attempt that made it.

Ownership of a running task is (running, worker_id, attempt). Two things follow,
and each is a behavior the lease's clock used to get wrong:

  - a lease that ran out is still its attempt's until someone recovers it, so
    work that finished late is kept rather than thrown away and redone;
  - a worker that lost a task and claimed it again holds it under the same worker
    id, and what is left of the first attempt must not be able to write to the
    second.

The statement-level half is pinned by the conformance scenarios
(owned_write_outlives_its_lease, stale_attempt_is_fenced,
heartbeat_batch_fences_per_row); this file pins that the context and the worker
actually name their attempt. The Node twin (test/attempt-fencing.test.ts) asserts
the same behaviors.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from cairnq import LostLease
from cairnq.context import TaskContext

from .helpers import all_terminal, wait_for


async def test_a_handler_that_outlived_its_lease_keeps_its_result_when_nobody_recovered_the_task(
    backend,
):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=1, lease_ms=150)
    calls = 0

    @worker.task("job")
    async def job(ctx):
        nonlocal calls
        calls += 1
        # Longer than the lease, with the loop held so no heartbeat can renew it:
        # a stalled process, a long GC pause, a laptop that went to sleep.
        time.sleep(0.4)
        return {"done": True}

    task = await client.submit("job", {})
    async with worker.background():
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    after = await client.get(task.id)
    assert after.status == "succeeded"
    assert after.result == {"done": True}
    assert after.attempt == 1
    assert calls == 1


async def test_a_handler_left_over_from_an_earlier_attempt_cannot_finish_the_one_this_worker_claimed_again(
    backend, monkeypatch
):
    client = await backend.client()
    # A lease long enough that the second attempt keeps it on a slow machine:
    # its beats come every 200ms and it is lost only after 600ms without one.
    # At 150ms a stall of a tenth of a second lost it, and the attempt after
    # that one is nobody's to finish here.
    worker = backend.worker(
        poll_interval_ms=20, concurrency=2, lease_ms=600, on_error=lambda *_: None
    )
    # Heartbeats fail until the second attempt starts — a database that was
    # briefly unreachable. The lease runs out under a handler that is still
    # working, and this same worker, with a slot free, claims the task again.
    store = worker._store
    beat = store.heartbeat_batch
    outage = True

    async def flaky_beat(**kwargs):
        if outage:
            raise ConnectionError("connection reset")
        return await beat(**kwargs)

    monkeypatch.setattr(store, "heartbeat_batch", flaky_beat)

    contexts: list[TaskContext] = []
    gates: list[asyncio.Event] = []

    @worker.task("job")
    async def job(ctx):
        nonlocal outage
        contexts.append(ctx)
        n = len(contexts)
        if n == 2:
            outage = False
        gate = asyncio.Event()
        gates.append(gate)
        await gate.wait()
        return {"from": n}

    task = await client.submit("job", {})
    async with worker.background():
        await wait_for(lambda: len(contexts) == 2, timeout_s=5.0)
        assert [c.attempt for c in contexts] == [1, 2]
        # The first handler is told: the next beat does not find its attempt.
        await wait_for(lambda: contexts[0].lost_lease, timeout_s=2.0)
        gates[0].set()
        await asyncio.sleep(0.1)
        gates[1].set()
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    after = await client.get(task.id)
    assert after.status == "succeeded"
    assert after.attempt == 2
    assert after.result == {"from": 2}
    assert contexts[0].lost_lease is True
    assert contexts[1].lost_lease is False


async def test_a_context_is_refused_once_its_attempt_has_been_replaced_under_the_same_worker_id(
    backend,
):
    client = await backend.client()
    task = await client.submit("job", {})

    async def claim(lease_ms: int):
        (claimed,) = await client.store.claim(
            queues=["default"], worker_id="w1", lease_ms=lease_ms
        )
        return claimed

    first = await claim(50)
    stale = TaskContext(client.store, first, "w1", 50)
    await asyncio.sleep(0.15)
    second = await claim(5_000)
    current = TaskContext(client.store, second, "w1", 5_000)
    assert [first.attempt, second.attempt] == [1, 2]

    with pytest.raises(LostLease):
        await stale.progress(0.9)
    assert stale.lost_lease is True
    # Asked of the database, not of the flag the refusal above just set.
    with pytest.raises(LostLease):
        await TaskContext(client.store, first, "w1", 50).succeed({"from": "stale"})
    with pytest.raises(LostLease):
        await TaskContext(client.store, first, "w1", 50).fail("stale")

    assert (await client.get(task.id)).progress is None
    await current.progress(0.5)
    await current.succeed({"from": "current"})

    after = await client.get(task.id)
    assert after.status == "succeeded"
    assert after.attempt == 2
    assert after.result == {"from": "current"}
    assert current.lost_lease is False


async def test_a_context_can_write_after_its_lease_ran_out_while_the_attempt_is_still_its_own(
    backend,
):
    client = await backend.client()
    task = await client.submit("job", {})
    (claimed,) = await client.store.claim(queues=["default"], worker_id="w1", lease_ms=50)
    ctx = TaskContext(client.store, claimed, "w1", 50)
    await asyncio.sleep(0.15)

    await ctx.progress(0.5)
    await ctx.heartbeat()
    assert ctx.lost_lease is False
    await ctx.succeed({"late": True})

    after = await client.get(task.id)
    assert after.status == "succeeded"
    assert after.attempt == 1
    assert after.result == {"late": True}
