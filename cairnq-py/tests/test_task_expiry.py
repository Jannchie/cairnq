""" "Not worth doing unless it starts soon", said three ways:

- `expires_in_ms` at submit: a task no worker started in time is never handed to
  a handler and ends `failed` with code `expired`;
- `cancel(id, if_queued=True)`: cancel a task only if no worker has it, decided
  in the statement itself rather than by a read that a claim can outrun;
- `call(..., cancel_on_timeout=True)`: a caller that stops waiting takes its
  task with it.

The state transitions are pinned for both SDKs by the conformance scenarios
(expiry_*.json, cancel_if_queued.json). What is here is the part a scenario
cannot express: a real worker, a real handler, and the client's own errors.

Mirrors cairnq-node/test/task-expiry.test.ts.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from cairnq import TaskFailed, TaskTimeout

from .helpers import all_terminal, wait_for


async def test_a_task_past_its_deadline_is_never_run(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    ran: list[str] = []

    @worker.task("job")
    async def job(ctx):
        ran.append(ctx.task_id)
        return {}

    late = await client.submit("job", {}, expires_in_ms=60)
    plain = await client.submit("job", {})
    await asyncio.sleep(0.2)

    async with worker.background():
        await wait_for(lambda: all_terminal(client, [late.id, plain.id]), timeout_s=5.0)

    assert ran == [plain.id]
    settled = await client.get(late.id)
    assert settled.status == "failed"
    assert settled.attempt == 0
    assert settled.error["code"] == "expired"
    assert settled.error["retryable"] is False


async def test_an_expired_task_reaches_its_caller_as_task_failed(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    ran = False

    @worker.task("job")
    async def job(ctx):
        nonlocal ran
        ran = True
        return {}

    # Submitted and waited on before any worker exists; the worker that comes up
    # after the deadline is what settles it.
    pending = asyncio.ensure_future(
        client.call("job", {}, expires_in_ms=60, timeout_ms=5_000)
    )
    await asyncio.sleep(0.2)
    async with worker.background():
        with pytest.raises(TaskFailed) as failed:
            await pending

    assert failed.value.code == "expired"
    assert ran is False


async def test_a_task_started_in_time_finishes_after_its_deadline(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=2)
    started = asyncio.Event()
    gate = asyncio.Event()

    @worker.task("slow")
    async def slow(ctx):
        started.set()
        await gate.wait()
        return {"done": True}

    @worker.task("probe")
    async def probe(ctx):
        return {}

    async with worker.background():
        # Connection setup must not consume the task's start deadline.
        await client.call("probe", {}, poll_ms=10)
        task = await client.submit("slow", {}, expires_in_ms=500)
        await asyncio.wait_for(started.wait(), 5)
        await asyncio.sleep(0.6)
        # Claimed after the deadline: the claim transaction that took it also
        # swept for expired tasks, with `slow` still running.
        swept = await client.submit("probe", {})
        await wait_for(lambda: all_terminal(client, [swept.id]), timeout_s=5.0)
        assert (await client.get(task.id)).status == "running"
        gate.set()
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    final = await client.get(task.id)
    assert final.status == "succeeded"
    assert final.result == {"done": True}


async def test_a_deadline_the_task_could_never_meet_is_rejected(backend):
    client = await backend.client()
    with pytest.raises(ValueError, match="expires_in_ms"):
        await client.submit("job", {}, expires_in_ms=0)
    with pytest.raises(ValueError, match="expires_in_ms"):
        await client.submit("job", {}, expires_in_ms=100, delay_ms=100)
    assert await client.list() == []


async def test_cancel_if_queued_leaves_a_running_task_alone(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    started = asyncio.Event()
    gate = asyncio.Event()
    saw_cancel = True

    @worker.task("job")
    async def job(ctx):
        nonlocal saw_cancel
        started.set()
        await gate.wait()
        saw_cancel = await ctx.canceled()
        return {"ok": True}

    task = await client.submit("job", {})
    async with worker.background():
        await asyncio.wait_for(started.wait(), 5)
        assert await client.cancel(task.id, if_queued=True) is None
        gate.set()
        await wait_for(lambda: all_terminal(client, [task.id]), timeout_s=5.0)

    assert saw_cancel is False
    assert (await client.get(task.id)).status == "succeeded"


async def test_cancel_if_queued_cancels_a_queued_task_so_it_never_runs(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    ran: list[str] = []

    @worker.task("job")
    async def job(ctx):
        ran.append(ctx.task_id)
        return {}

    dropped = await client.submit("job", {})
    canceled = await client.cancel(dropped.id, if_queued=True)
    assert canceled is not None and canceled.status == "canceled"

    kept = await client.submit("job", {})
    async with worker.background():
        await wait_for(lambda: all_terminal(client, [kept.id]), timeout_s=5.0)
    assert ran == [kept.id]


async def test_call_cancels_an_unclaimed_task_on_timeout_when_asked(backend):
    client = await backend.client()
    with pytest.raises(TaskTimeout) as timeout:
        await client.call("job", {}, timeout_ms=80, poll_ms=10, cancel_on_timeout=True)

    assert timeout.value.task is not None and timeout.value.task.status == "canceled"
    assert (await client.get(timeout.value.task_id)).status == "canceled"


async def test_call_reports_a_task_that_settled_before_the_cancel_as_it_ended(backend):
    """The cancel returns None for a task that is already terminal — one that
    settled between the wait's last poll and the cancel. The snapshot the wait
    took still says queued then, and is not what the caller should be told."""
    client = await backend.client()
    wait = client.wait

    async def settles_late(task_id, **kwargs):
        try:
            return await wait(task_id, **kwargs)
        except TaskTimeout:
            await client.cancel(task_id)
            raise

    client.wait = settles_late
    with pytest.raises(TaskTimeout) as timeout:
        await client.call("job", {}, timeout_ms=80, poll_ms=10, cancel_on_timeout=True)

    assert timeout.value.task is not None and timeout.value.task.status == "canceled"


async def test_call_asks_a_running_handler_to_stop_on_timeout_when_asked(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)
    observed = False

    @worker.task("slow")
    async def slow(ctx):
        nonlocal observed
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if await ctx.canceled():
                observed = True
                return {}
            await asyncio.sleep(0.01)
        return {}

    @worker.task("probe")
    async def probe(ctx):
        return {}

    async with worker.background():
        await client.call("probe", {}, poll_ms=10)
        with pytest.raises(TaskTimeout) as timeout:
            await client.call("slow", {}, timeout_ms=200, poll_ms=10, cancel_on_timeout=True)
        task_id = timeout.value.task_id
        await wait_for(lambda: all_terminal(client, [task_id]), timeout_s=5.0)

    assert timeout.value.task is not None
    assert timeout.value.task.status == "running"
    assert timeout.value.task.cancel_requested_at_ms is not None
    assert observed is True
    assert (await client.get(task_id)).status == "canceled"


async def test_call_leaves_the_task_queued_on_timeout_by_default(backend):
    client = await backend.client()
    with pytest.raises(TaskTimeout) as timeout:
        await client.call("job", {}, timeout_ms=60, poll_ms=10)
    assert (await client.get(timeout.value.task_id)).status == "queued"
