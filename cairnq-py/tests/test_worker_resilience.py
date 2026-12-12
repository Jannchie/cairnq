"""Worker resilience. Each test here pins a way the run loop used to give up or
stay silent rather than carry on:
  - a store error while finalizing a task vanished into an un-retrieved asyncio
    task, so the operator saw nothing at all;
  - a transient error from claim() propagated out of run() and ended the loop;
  - a lost lease was invisible to the handler, which kept doing side effects next
    to the task's new owner."""

from __future__ import annotations

import asyncio
import sqlite3

import pytest

from cairnq import Worker
from cairnq.errors import LostLease
from cairnq.store.sqlite import SQLiteStore

from .helpers import all_terminal, wait_for


async def test_store_error_while_finalizing_is_reported_not_swallowed(client, db_path):
    store = SQLiteStore(db_path)
    await store.connect()

    async def boom(**_kwargs):
        raise RuntimeError("disk I/O error")

    store.complete = boom
    errors: list[BaseException] = []
    worker = Worker(
        store, ["default"], poll_interval_ms=20, on_error=lambda exc, info: errors.append(exc)
    )

    @worker.task("job")
    async def job(ctx):
        return {"ok": True}

    async with worker.background():
        await client.submit("job", {})
        await wait_for(lambda: len(errors) > 0)
    await store.close()

    assert errors, "a store failure while finalizing must reach on_error"
    assert "disk I/O error" in str(errors[0])


async def test_keeps_polling_after_a_transient_claim_error(client, db_path):
    store = SQLiteStore(db_path)
    await store.connect()
    real_claim = store.claim_session
    calls = 0

    async def flaky_claim(**kwargs):
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise sqlite3.OperationalError("database is locked")
        return await real_claim(**kwargs)

    store.claim_session =flaky_claim
    errors: list[BaseException] = []
    worker = Worker(
        store, ["default"], poll_interval_ms=10, on_error=lambda exc, info: errors.append(exc)
    )

    @worker.task("job")
    async def job(ctx):
        return {"ok": True}

    async with worker.background():
        result = await client.call("job", {}, timeout_ms=5_000, poll_ms=20)
    await store.close()

    assert result == {"ok": True}
    assert len(errors) >= 2


async def test_lost_lease_is_signalled_to_the_running_handler(client, db_path):
    worker = Worker.sqlite(
        db_path,
        queues=["default"],
        poll_interval_ms=20,
        # The beat is lease/3, so a short lease is what makes the takeover below
        # visible to the handler inside the test's window.
        lease_ms=600,
    )
    observed = {"flag": False, "event": False}

    @worker.task("job")
    async def job(ctx):
        for _ in range(300):
            if ctx.lost_lease:
                break
            await asyncio.sleep(0.01)
        observed["flag"] = ctx.lost_lease
        observed["event"] = ctx.lease_lost.is_set()
        return {"ok": True}

    async with worker.background():
        t = await client.submit("job", {})

        def is_running() -> bool:
            conn = sqlite3.connect(db_path)
            try:
                row = conn.execute(
                    "select status from cairnq_tasks where id = ?", (t.id,)
                ).fetchone()
                return bool(row and row[0] == "running")
            finally:
                conn.close()

        await wait_for(is_running)
        # Simulate another worker taking the task over mid-flight.
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                "update cairnq_tasks set worker_id = 'someone_else' where id = ?", (t.id,)
            )
            conn.commit()
        finally:
            conn.close()
        await wait_for(lambda: observed["flag"])

    assert observed["flag"] is True
    assert observed["event"] is True


async def test_run_drains_in_flight_tasks_however_it_exits(db_path, client):
    """run() promises that when it returns, nothing it started is still running —
    serve() closes the store the moment it returns, and a handler still holding
    the connection would fault. Pinned in both SDKs so the guarantee is known to
    hold on each rather than assumed from one."""
    store = SQLiteStore(db_path)
    await store.connect()
    real_claim = store.claim_session
    calls = {"n": 0}

    async def broken_claim(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return await real_claim(**kwargs)
        return object()  # a store that breaks its own contract: truthy, not a list

    store.claim_session =broken_claim
    finished = {"flag": False}
    # Two slots, so the loop comes back around to the broken claim while the first
    # task is still running.
    worker = Worker(store, ["default"], poll_interval_ms=5, concurrency=2)

    @worker.task("job")
    async def job(ctx):
        await asyncio.sleep(0.2)
        finished["flag"] = True
        return {}

    await client.submit("job", {})
    with pytest.raises(TypeError):
        await worker.run()
    assert finished["flag"], "run() returned while a handler was still running"
    await store.close()


# --------------------------------------------------------------- max_run_ms
# Why the ceiling exists: see the max_run_ms comment in Worker.__init__.


async def test_hung_handler_is_abandoned_at_max_run_ms(client, db_path):
    worker = Worker.sqlite(db_path, poll_interval_ms=20, max_run_ms=100)
    cancelled = asyncio.Event()

    @worker.task("hang")
    async def hang(ctx):
        try:
            await asyncio.Event().wait()  # never set: hung for good
        finally:
            cancelled.set()

    task = await client.submit("hang", {}, max_attempts=1)
    async with worker.background():
        final = await client.wait(task.id, timeout_ms=3_000, poll_ms=20)
        # The handler task is genuinely cancelled, not left running.
        await asyncio.wait_for(cancelled.wait(), 2)

    assert final.failed
    assert final.error["code"] == "handler_timeout"


async def test_timed_out_attempt_is_retried_with_backoff(client, db_path):
    worker = Worker.sqlite(db_path, poll_interval_ms=20, max_run_ms=100, retry_backoff_ms=1)
    attempts: list[int] = []

    @worker.task("flaky")
    async def flaky(ctx):
        attempts.append(ctx.attempt)
        if ctx.attempt == 1:
            await asyncio.Event().wait()  # hang only on the first attempt
        return {"attempt": ctx.attempt}

    task = await client.submit("flaky", {})
    async with worker.background():
        final = await client.wait(task.id, timeout_ms=3_000, poll_ms=20)

    assert final.succeeded
    assert final.result == {"attempt": 2}
    assert attempts == [1, 2]


async def test_timeout_frees_the_concurrency_slot(client, db_path):
    # concurrency=1: the hung task occupies the only slot until the ceiling
    # abandons it; the queued task must then run rather than wait for a lease.
    worker = Worker.sqlite(db_path, poll_interval_ms=20, max_run_ms=100, lease_ms=60_000)

    @worker.task("hang")
    async def hang(ctx):
        await asyncio.Event().wait()

    @worker.task("quick")
    async def quick(ctx):
        return {"ok": True}

    await client.submit("hang", {}, max_attempts=1)
    async with worker.background():
        result = await client.call("quick", {}, timeout_ms=3_000, poll_ms=20)

    assert result == {"ok": True}


async def test_ctx_writes_short_circuit_once_the_lease_is_lost():
    """Why writes must short-circuit locally, not just at the store's
    ownership check: see TaskContext._owned."""
    from cairnq.context import TaskContext
    from cairnq.models import Task

    class ExplodingStore:
        def __getattr__(self, name):
            raise AssertionError("a lease-lost context must not touch the store")

    task = Task(id="t1", name="job", queue="default", status="running", payload={}, metadata={})
    ctx = TaskContext(ExplodingStore(), task, "w1", 1_000)
    ctx._mark_lease_lost()
    with pytest.raises(LostLease):
        await ctx.progress(0.5)
    with pytest.raises(LostLease):
        await ctx.heartbeat()


# ------------------------------------------------------------ on_error itself
# The hook is called inside a guard that swallows whatever it raises, so a hook
# that cannot be called at all used to fail on every report and say nothing: a
# worker whose claims were failing looked exactly like an idle one.


@pytest.mark.parametrize(
    "hook",
    [lambda error: None, lambda: None, lambda exc, info, extra: None],
    ids=["one-argument", "no-arguments", "three-required"],
)
def test_on_error_with_the_wrong_arity_is_rejected_at_construction(db_path, hook):
    """`Retention.on_error` takes one argument, which makes the one-argument
    lambda the natural mistake. It is a static fact about the callable, so it is
    refused where the worker is built rather than swallowed on every call."""
    with pytest.raises(TypeError, match=r"on_error\(exc, info\)"):
        Worker.sqlite(db_path, on_error=hook)


def test_on_error_accepts_every_shape_that_takes_two_arguments(db_path):
    import functools

    class Reporter:
        def report(self, exc, info):
            pass

    def with_default(exc, info=None):
        pass

    def variadic(*args, **kwargs):
        pass

    def three(tag, exc, info):
        pass

    for hook in (
        lambda exc, info: None,
        with_default,
        variadic,
        Reporter().report,
        functools.partial(three, "worker-1"),
    ):
        Worker.sqlite(db_path, on_error=hook)


async def test_a_raising_on_error_is_logged_once_and_the_worker_carries_on(
    client, db_path, caplog
):
    store = SQLiteStore(db_path)
    await store.connect()
    real_complete = store.complete
    failures = 0

    async def flaky(**kwargs):
        nonlocal failures
        if failures < 2:
            failures += 1
            raise RuntimeError("disk I/O error")
        return await real_complete(**kwargs)

    store.complete = flaky

    def hook(exc, info):
        raise KeyError("the hook has a bug of its own")

    worker = Worker(store, ["default"], poll_interval_ms=20, on_error=hook)

    @worker.task("job")
    async def job(ctx):
        return {"ok": True}

    with caplog.at_level("ERROR", logger="cairnq"):
        async with worker.background():
            # One at a time: the two failures have to be spent before the task
            # that proves the worker carried on, and tasks claimed in one poll
            # finish in no promised order.
            for spent in (1, 2):
                await client.submit("job", {})
                await wait_for(lambda spent=spent: failures >= spent)
            last = (await client.submit("job", {})).id
            await wait_for(lambda: _status(client, last, "succeeded"))
    await store.close()

    logged = [r for r in caplog.records if r.name == "cairnq"]
    assert len(logged) == 1, "a broken hook fails every time; it is logged once"
    # Both halves: what the hook was handed, and what the hook itself raised.
    assert "disk I/O error" in logged[0].getMessage()
    assert logged[0].exc_info is not None and logged[0].exc_info[0] is KeyError
    assert (await client.get(last)).status == "succeeded"


async def _status(client, task_id: str, status: str) -> bool:
    return (await client.get(task_id)).status == status


# -------------------------------------------------- a handler's CancelledError
# CancelledError is a BaseException, so it passed every `except Exception` on
# the way out of a call: the task was neither failed nor completed, nothing was
# reported, and it sat `running` until its lease expired — burning an attempt
# and surfacing as `lease_expired` with no trace of what happened.


@pytest.mark.parametrize("max_run_ms", [None, 5_000], ids=["no-ceiling", "max_run_ms"])
async def test_a_handlers_own_cancelled_error_fails_the_task_retryably(
    client, db_path, max_run_ms
):
    worker = Worker.sqlite(
        db_path,
        poll_interval_ms=20,
        lease_ms=60_000,
        retry_backoff_ms=0,
        max_run_ms=max_run_ms,
    )
    attempts = 0

    @worker.task("job")
    async def job(ctx):
        nonlocal attempts
        attempts += 1
        child = asyncio.ensure_future(asyncio.sleep(10))
        child.cancel()
        await child  # raises CancelledError; the worker cancelled nothing

    @worker.task("after")
    async def after(ctx):
        return {"ok": True}

    async with worker.background():
        task = await client.submit("job", {}, max_attempts=2)
        await wait_for(lambda: _status(client, task.id, "failed"))
        # The slot came back: the call ended, rather than hanging on a lease.
        later = await client.submit("after", {})
        await wait_for(lambda: _status(client, later.id, "succeeded"))

    final = await client.get(task.id)
    # Well inside the 60s lease: these attempts were settled, not recovered.
    assert final.status == "failed"
    assert attempts == 2 and final.attempt == 2
    assert final.error["type"] == "CancelledError"
    assert final.error["code"] == "handler_error"
    assert (await client.get(later.id)).status == "succeeded"


async def test_a_cancelled_worker_returns_only_after_its_handler_has_unwound(client, db_path):
    # Whoever cancels a worker closes its store next. A handler's cleanup
    # still running at that point writes through a closed connection, so
    # run() must not return before the handler it cancelled has ended.
    worker = Worker.sqlite(db_path, poll_interval_ms=20, lease_ms=60_000)
    started = asyncio.Event()
    unwound = False

    @worker.task("job")
    async def job(ctx):
        nonlocal unwound
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0.1)  # cleanup that takes a moment
            unwound = True

    await client.submit("job", {})
    run = asyncio.ensure_future(worker.run())
    await asyncio.wait_for(started.wait(), 5)
    # Once ends the loop and waits for the handler; twice reaches the handler.
    run.cancel()
    await asyncio.sleep(0.05)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert unwound is True
    await worker.close()


async def test_a_batch_handlers_cancelled_error_fails_every_task_it_left(client, db_path):
    worker = Worker.sqlite(db_path, poll_interval_ms=20, lease_ms=60_000)

    @worker.task("embed", batch=4)
    async def embed(items):
        await items[0].succeed({"done": True})
        raise asyncio.CancelledError

    ids = [(await client.submit("embed", {}, max_attempts=1)).id for _ in range(3)]
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids))

    statuses = sorted([(await client.get(i)).status for i in ids])
    assert statuses == ["failed", "failed", "succeeded"]
