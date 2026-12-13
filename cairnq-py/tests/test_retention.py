"""Retention as a handle option rather than a chore.

`purge` is the only thing that removes rows, and a queue whose payloads carry real
data leaks disk until someone remembers to schedule it. These pin what the
built-in sweep does — and, as much, what it refuses to do: purge on startup, hold
the write lock for a whole backlog, or outlive the store it writes to.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from cairnq import CairnQ
from cairnq.retention import DEFAULT_LIMIT, Retention, RetentionRule, RetentionSweeper

from .helpers import fail_one as _fail_one
from .helpers import finish_one as _finish_one


async def _wait_for(cond, timeout_s: float = 3.0) -> None:
    """Wait until `cond` holds, or give up so the test's own assertion reports
    what went wrong instead of an opaque timeout."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        if await cond():
            return
        await asyncio.sleep(0.01)


async def _is_gone(client: CairnQ, task_id: str) -> bool:
    return await client.get(task_id) is None


# Both dialects: purge is the statement whose optional filters `specialize`
# rewrites, and the two dialects reach an index by different routes — SQLite
# needs the rewrite because it plans before the parameters have values, Postgres
# re-plans and folds the branch itself. A sweep that quietly matched nothing on
# one of them would look exactly like a sweep with nothing to do.
#
# The handle's own sweeper runs on the default hourly interval, so the
# timer-driven cases drive a RetentionSweeper directly against the same store.
# What the handle adds over that is wiring, and the startup case below is where
# that wiring is observable.
async def test_deletes_terminal_tasks_past_the_cutoff(backend):
    client = await backend.client()
    done = await _finish_one(client)
    live = await client.submit("job", {})

    sweeper = RetentionSweeper(client.store, Retention(older_than_ms=0, interval_ms=20))
    sweeper.start()
    try:
        await _wait_for(lambda: _is_gone(client, done))
        assert await client.get(done) is None
        # Only terminal rows go: the queued task is still there to be claimed.
        assert (await client.get(live.id)).status == "queued"
    finally:
        await sweeper.stop()


# Builds its own handle rather than taking one from the fixture: the fixture
# connects, and connecting is the thing under test. SQLite-only for the same
# reason — lazy connect is a TaskStore property, not a dialect one.
@pytest.mark.backends("sqlite", because="lazy connect is a TaskStore property, not a dialect one")
async def test_starts_without_an_explicit_connect(db_path):
    # connect() is optional — every operation connects lazily through it — so
    # retention that only ran for callers who remembered to call it would be a
    # silent leak in the feature that exists to prevent one.
    client = CairnQ.sqlite(db_path)
    sweeper = RetentionSweeper(client.store, Retention(older_than_ms=0, interval_ms=20))
    sweeper.start()  # sweeping a store nothing has connected yet
    try:
        done = await _finish_one(client)  # first store touch: no connect() above
        await _wait_for(lambda: _is_gone(client, done))
        assert await client.get(done) is None
    finally:
        await sweeper.stop()
        await client.close()


async def test_keeps_tasks_that_have_not_aged_out(backend):
    client = await backend.client()
    done = await _finish_one(client)
    sweeper = RetentionSweeper(client.store, Retention(older_than_ms=3_600_000, interval_ms=20))
    sweeper.start()
    try:
        await asyncio.sleep(0.08)
        assert await client.get(done) is not None
    finally:
        await sweeper.stop()


async def test_does_not_purge_on_startup(backend):
    # A process that restarts often would otherwise issue a write burst on every
    # boot — exactly when the store is busiest. Through the handle, since this is
    # the one thing the handle's own sweeper does at construction time.
    client = await backend.client(retention=0)
    done = await _finish_one(client)
    await asyncio.sleep(0.05)
    assert await client.get(done) is not None


# ...but soon after. A whole interval before the first sweep — an hour, by
# default — meant a process that never lived that long never swept at all.
async def test_sweeps_soon_after_start_not_a_whole_interval_later(backend):
    client = await backend.client()
    done = await _finish_one(client)
    sweeper = RetentionSweeper(
        client.store,
        Retention(older_than_ms=0, interval_ms=3_600_000, first_sweep_delay_ms=20),
    )
    sweeper.start()
    try:
        await _wait_for(lambda: _is_gone(client, done))
        assert await client.get(done) is None
    finally:
        await sweeper.stop()


async def test_applies_the_retention_rules_on_demand_through_the_handle(backend):
    client = await backend.client(retention=0)
    done = await _finish_one(client)
    live = await client.submit("job", {})
    # A cutoff of 0 means "finished before now", so step past the millisecond
    # the task finished in. The handle's own sweeper is still half a minute from
    # its first sweep, so what deletes the row is this call.
    await asyncio.sleep(0.005)
    assert await client.sweep() == 1
    assert await client.get(done) is None
    assert (await client.get(live.id)).status == "queued"

    # Without rules there is nothing to apply, and saying so beats returning 0.
    plain = await backend.client()
    with pytest.raises(RuntimeError, match="retention"):
        await plain.sweep()


async def test_stops_on_close_without_leaving_a_purge_behind(backend):
    client = await backend.client()
    done = await _finish_one(client)
    sweeper = RetentionSweeper(client.store, Retention(older_than_ms=0, interval_ms=10))
    sweeper.start()
    await _wait_for(lambda: _is_gone(client, done))
    # stop() awaits the sweep in flight, so nothing after this can be mid-write
    # against a store that is already gone.
    await sweeper.stop()
    await client.close()

    reopened = await backend.client()
    assert await reopened.get(done) is None


async def test_keeps_sweeping_after_a_sweep_that_threw(backend):
    client = await backend.client()
    store = client.store
    real_purge = store.purge
    failures = 2

    async def flaky(**kwargs):
        nonlocal failures
        if failures > 0:
            failures -= 1
            raise RuntimeError("database is locked")
        return await real_purge(**kwargs)

    store.purge = flaky
    done = await _finish_one(client)

    sweeper = RetentionSweeper(store, Retention(older_than_ms=0, interval_ms=20))
    sweeper.start()
    try:
        # A purge that failed because the database was busy is not a reason to
        # stop retaining, so the schedule survives it.
        await _wait_for(lambda: _is_gone(client, done))
        assert await client.get(done) is None
        assert failures == 0
    finally:
        await sweeper.stop()
        store.purge = real_purge


async def test_refuses_a_cutoff_or_interval_that_cannot_mean_anything(backend):
    with pytest.raises(ValueError, match="older_than_ms"):
        await backend.client(retention=-1)
    client = await backend.client()
    with pytest.raises(ValueError, match="interval_ms"):
        RetentionSweeper(client.store, Retention(older_than_ms=0, interval_ms=0))


async def test_keeps_each_status_on_its_own_clock(backend):
    # Retention needs are tiered: succeeded rows are spent once consumed, failed
    # ones are worth keeping for diagnosis. A status the mapping does not name is
    # never swept — granularity is an explicit statement of what may go.
    client = await backend.client(retention=Retention(older_than_ms={"succeeded": 0}, interval_ms=20))
    done = await _finish_one(client)
    failed = await _fail_one(client)

    await _wait_for(lambda: _is_gone(client, done))
    assert await client.get(done) is None
    assert (await client.get(failed)).status == "failed"


def test_refuses_a_per_status_mapping_that_names_nothing_or_a_live_status():
    with pytest.raises(ValueError, match="at least one rule"):
        Retention(older_than_ms={})
    with pytest.raises(ValueError, match="terminal"):
        Retention(older_than_ms={"queued": 0})
    with pytest.raises(ValueError, match=">= 0"):
        Retention(older_than_ms={"succeeded": -1})


def test_refuses_a_rule_sequence_that_names_nothing_or_a_rule_purge_would_reject():
    with pytest.raises(ValueError, match="at least one rule"):
        Retention(older_than_ms=[])
    with pytest.raises(ValueError, match="terminal"):
        Retention(older_than_ms=[RetentionRule(older_than_ms=0, status="queued")])
    with pytest.raises(ValueError, match=">= 0"):
        Retention(older_than_ms=[RetentionRule(older_than_ms=-1)])


async def test_sweeps_each_rule_on_its_own_cutoff(backend):
    client = await backend.client()
    # The shape the whole feature is for: one installation, two workloads — an
    # RPC result spent on read, a job's failure kept for diagnosis. Without a
    # queue dimension the shorter-lived one would set the retention for both.
    rpc = await _finish_one(client, queue="rpc")
    job = await _finish_one(client, queue="jobs")
    broken = await _fail_one(client, queue="jobs")
    await asyncio.sleep(0.01)  # purge deletes strictly-older rows

    sweeper = RetentionSweeper(
        client.store,
        Retention(
            older_than_ms=[
                RetentionRule(queue="rpc", older_than_ms=0),
                RetentionRule(queue="jobs", status="failed", older_than_ms=3_600_000),
            ],
            interval_ms=3_600_000,
        ),
    )
    assert await sweeper.sweep() == 1
    assert await client.get(rpc) is None
    # Neither jobs row matched: the succeeded one has no rule at all, and the
    # failed one has an hour to go.
    assert (await client.get(job)).status == "succeeded"
    assert (await client.get(broken)).status == "failed"


async def test_reports_a_failed_sweep_through_on_error(backend):
    errors: list[BaseException] = []
    client = await backend.client(
        retention=Retention(older_than_ms=0, interval_ms=20, on_error=errors.append)
    )
    store = client.store
    # Touch the store so the lazy connect runs — the sweeper starts on connect.
    assert await client.stats() == {}

    async def broken_purge(**kwargs):
        raise RuntimeError("database is locked")

    async def _reported() -> bool:
        return len(errors) > 0

    real_purge = store.purge
    store.purge = broken_purge
    try:
        await _wait_for(_reported)
        assert "locked" in str(errors[0])
    finally:
        store.purge = real_purge


class _ScriptedStore:
    """A store whose `purge` hands back a scripted sequence of batch sizes, then
    nothing.

    The drain loop keeps going while a batch comes back full, and "full" is now a
    fixed 1000 — so a real backlog spanning more than one statement would be 1001
    seeded rows per test. The loop reads nothing but how many ids came back, so
    scripting the batches exercises the same code in milliseconds."""

    def __init__(self, *sizes: int):
        self._sizes = sizes
        self._call = 0

    async def purge(self, **kwargs):
        n = self._sizes[self._call] if self._call < len(self._sizes) else 0
        self._call += 1
        return [f"t{self._call}-{i}" for i in range(n)]


# Dialect-free: every one of these is about the drain loop's own bookkeeping,
# which never reaches SQL.
async def test_waits_about_half_a_minute_for_the_first_sweep(monkeypatch):
    naps: list[float] = []

    async def record(self, ms):
        naps.append(ms)
        await self._stop.wait()

    monkeypatch.setattr(RetentionSweeper, "_sleep", record)

    async def first_nap(**options) -> float:
        sweeper = RetentionSweeper(_ScriptedStore(), Retention(older_than_ms=0, **options))
        sweeper.start()
        await asyncio.sleep(0)  # let the loop reach its first sleep
        await sweeper.stop()
        return naps[-1]

    drawn = [await first_nap() for _ in range(20)]
    assert all(15_000 <= nap <= 45_000 for nap in drawn)
    # Jittered: replicas booted together must not all sweep in one second.
    assert len(set(drawn)) > 1
    # Never longer than the interval, and an explicit value is taken as given.
    assert await first_nap(interval_ms=20) == 20
    assert await first_nap(first_sweep_delay_ms=0) == 0
    with pytest.raises(ValueError, match="first_sweep_delay_ms"):
        Retention(older_than_ms=0, first_sweep_delay_ms=-1)


async def test_drains_a_backlog_larger_than_one_statement():
    sweeper = RetentionSweeper(_ScriptedStore(DEFAULT_LIMIT, DEFAULT_LIMIT, 7), Retention(older_than_ms=0))
    assert await sweeper.sweep() == 2 * DEFAULT_LIMIT + 7


async def test_stops_promptly_after_an_on_demand_sweep():
    """stop() must not wait out the interval an on-demand sweep ran under."""
    sweeper = RetentionSweeper(_ScriptedStore(DEFAULT_LIMIT), Retention(older_than_ms=0, interval_ms=3_600_000))
    sweeper.start()
    await sweeper.sweep()

    started_at = time.monotonic()
    await sweeper.stop()
    assert time.monotonic() - started_at < 1.0


async def test_stop_waits_for_an_on_demand_sweep_and_cuts_it_short():
    """close() stops the sweeper and then closes the store, on the promise
    that no purge outlives it. stop() used to wait for the scheduled loop
    only, so a sweep() somebody had called directly went on purging — into a
    store that was closing, or already closed."""
    release = asyncio.Event()
    calls = 0

    class _Slow:
        async def purge(self, **_filters):
            nonlocal calls
            calls += 1
            await release.wait()
            # A full batch: there is more to delete, were it to go on.
            return [f"t{calls}-{i}" for i in range(DEFAULT_LIMIT)]

    sweeper = RetentionSweeper(_Slow(), Retention(older_than_ms=0, interval_ms=3_600_000))
    sweep = asyncio.ensure_future(sweeper.sweep())
    await asyncio.sleep(0)  # now inside its first purge
    stop = asyncio.ensure_future(sweeper.stop())
    await asyncio.sleep(0.02)
    assert not stop.done(), "stop() returned with a purge still in flight"

    release.set()
    await asyncio.wait_for(stop, 2)
    assert sweep.done()
    assert sweep.result() == DEFAULT_LIMIT
    assert calls == 1


async def test_a_sweep_called_while_the_sweeper_is_stopping_purges_nothing():
    """stop() waits for the sweeps in flight. One called while it is still
    waiting would go on purging into the store its caller is about to close —
    so it does not start, in either SDK."""
    gate = asyncio.Event()
    calls = 0

    class Slow:
        async def purge(self, **_kwargs):
            nonlocal calls
            calls += 1
            await gate.wait()
            return []

    sweeper = RetentionSweeper(Slow(), Retention(older_than_ms=0, interval_ms=3_600_000))  # type: ignore[arg-type]
    first = asyncio.create_task(sweeper.sweep())
    await asyncio.sleep(0.01)
    stop = asyncio.create_task(sweeper.stop())
    await asyncio.sleep(0.01)  # stop() is now waiting on `first`

    assert await asyncio.wait_for(sweeper.sweep(), 1) == 0
    assert calls == 1

    gate.set()
    await asyncio.wait_for(stop, 1)
    await first
    assert calls == 1


async def test_a_stop_that_was_cancelled_does_not_leave_the_sweeper_stopped_for_good():
    """`asyncio.wait_for(client.close(), ...)` timing out cancels stop() while
    it waits. The stop mark stayed set from then on: every later sweep()
    returned 0 without a purge, and a restarted loop ended on its first
    check — retention off, with nothing to say so."""
    gate = asyncio.Event()
    calls = 0

    class Slow:
        async def purge(self, **_kwargs):
            nonlocal calls
            calls += 1
            await gate.wait()
            return []

    sweeper = RetentionSweeper(
        Slow(),  # type: ignore[arg-type]
        Retention(older_than_ms=0, interval_ms=3_600_000, first_sweep_delay_ms=0),
    )
    first = asyncio.create_task(sweeper.sweep())
    await asyncio.sleep(0.01)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(sweeper.stop(), 0.05)

    gate.set()
    assert await asyncio.wait_for(first, 1) == 0
    await asyncio.sleep(0.01)  # the stop's own bookkeeping, now nobody awaits it
    assert calls == 1

    # On demand, and on the schedule again.
    assert await asyncio.wait_for(sweeper.sweep(), 1) == 0
    assert calls == 2
    sweeper.start()
    await asyncio.sleep(0.05)
    assert calls == 3
    await asyncio.wait_for(sweeper.stop(), 1)


async def test_a_stopped_sweeper_still_drains_on_demand():
    """sweep() is documented as a direct call — "after a backfill, or from a
    maintenance command" — and stop() used to leave it crippled.

    `_stop` is how a sweep in flight cuts itself short, and stop() set it without
    ever clearing it. A later sweep() then returned after its FIRST batch,
    reporting success and leaving the rest behind with no indication anything had
    been skipped."""
    sweeper = RetentionSweeper(_ScriptedStore(DEFAULT_LIMIT, 5), Retention(older_than_ms=0, interval_ms=20))
    sweeper.start()
    await sweeper.stop()

    assert await sweeper.sweep() == DEFAULT_LIMIT + 5


async def test_hands_the_loop_back_between_batches_of_a_drain_after_a_stop():
    """The subtler half of the same bug: a spent stop signal made the
    between-batches yield resolve without ever handing the loop back, starving
    exactly the submits and claims the yield is there to protect."""
    sweeper = RetentionSweeper(_ScriptedStore(DEFAULT_LIMIT, 2), Retention(older_than_ms=0, interval_ms=20))
    sweeper.start()
    await sweeper.stop()

    ticked = False

    def tick() -> None:
        nonlocal ticked
        ticked = True

    # A real yield lets a callback already queued on the loop run somewhere in
    # the middle of the drain; a microtask-only "yield" would not.
    asyncio.get_running_loop().call_soon(tick)
    await sweeper.sweep()
    assert ticked


# Both dialects, for the same reason as the sweeper above — and more directly:
# these ARE the optional filters `specialize` rewrites, one per test.
async def test_purge_deletes_only_rows_matching_a_queue_filter(backend):
    client = await backend.client()
    rpc = await _finish_one(client, queue="rpc")
    job = await _finish_one(client, queue="jobs")
    await asyncio.sleep(0.01)  # purge deletes strictly-older rows; same-ms would miss

    assert await client.purge(queue="rpc") == [rpc]
    assert (await client.get(job)).status == "succeeded"


async def test_purge_deletes_only_rows_matching_a_status_filter(backend):
    client = await backend.client()
    done = await _finish_one(client)
    failed = await _fail_one(client)
    await asyncio.sleep(0.01)  # purge deletes strictly-older rows; same-ms would miss

    assert await client.purge(status="succeeded") == [done]
    assert (await client.get(failed)).status == "failed"


async def test_purge_deletes_only_rows_matching_a_name_filter(backend):
    client = await backend.client()
    alpha = await _finish_one(client, "alpha")
    beta = await _finish_one(client, "beta")
    await asyncio.sleep(0.01)  # purge deletes strictly-older rows; same-ms would miss

    assert await client.purge(name="alpha") == [alpha]
    assert (await client.get(beta)).status == "succeeded"


async def test_purge_refuses_a_status_filter_that_could_never_match(backend):
    client = await backend.client()
    with pytest.raises(ValueError, match="terminal"):
        await client.purge(status="queued")
