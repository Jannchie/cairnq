"""Resources: a call ceiling several names draw from.

The constraint that actually binds a worker doing heavy local work is several
*different* handlers contending for one scarce thing (a GPU, an index with a
single writer), so the ceiling belongs to that thing rather than to any one
name; at capacity 1 it is mutual exclusion across the names that join it. A name
that only needs to cap itself declares a resource of its own — which is also the
only way to cap one name, there being no per-name `concurrency`.

The gate is at claim, not inside the handler: a semaphore around the body would
let the task be claimed first, so it would hold a lease, burn a concurrency slot
and heartbeat while waiting its turn.
"""

from __future__ import annotations

import asyncio

import pytest

from cairnq import SQLiteStore, Worker

from .helpers import all_terminal, wait_for


async def _drain(client, ids, worker):
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)
    return {i: await client.get(i) for i in ids}


async def test_one_resource_excludes_calls_across_names(client, db_path):
    """The headline: two names, capacity 1, never in flight together — even with
    the worker itself free to run four calls."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=4, resources={"gpu": 1}
    )
    live = 0
    peak = 0
    seen: set[str] = set()

    async def hold(name: str) -> None:
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        seen.add(name)
        await asyncio.sleep(0.03)
        live -= 1

    @worker.task("render", resource="gpu")
    async def render(ctx, payload):
        await hold("render")

    @worker.task("compare", resource="gpu")
    async def compare(ctx, payload):
        await hold("compare")

    ids = [(await client.submit("render", {})).id for _ in range(4)]
    ids += [(await client.submit("compare", {})).id for _ in range(4)]
    tasks = await _drain(client, ids, worker)

    assert peak == 1, f"gpu capacity is 1 but {peak} calls held it at once"
    assert seen == {"render", "compare"}  # both names really did run
    assert all(t.status == "succeeded" for t in tasks.values())


async def test_capacity_above_one_is_a_shared_budget(client, db_path):
    """Not a boolean mutex: capacity 2 lets two of the sharing names run, and
    still no third."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=6, resources={"gpu": 2}
    )
    live = 0
    peak = 0

    async def hold(ctx, payload):
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        await asyncio.sleep(0.03)
        live -= 1

    for name in ("render", "compare", "segment"):
        worker.register(name, hold, resource="gpu")

    ids = [
        (await client.submit(name, {})).id
        for name in ("render", "compare", "segment")
        for _ in range(3)
    ]
    tasks = await _drain(client, ids, worker)

    assert peak == 2, f"gpu capacity is 2 but the peak was {peak}"
    assert all(t.status == "succeeded" for t in tasks.values())


async def test_a_resource_does_not_bound_names_outside_it(client, db_path):
    """A resource constrains its members and nothing else — work that does not
    name it keeps running while the resource is saturated."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=4, resources={"gpu": 1}
    )
    free_live = 0
    free_peak = 0

    @worker.task("render", resource="gpu")
    async def render(ctx, payload):
        await asyncio.sleep(0.05)

    @worker.task("thumbnail")
    async def thumbnail(ctx, payload):
        nonlocal free_live, free_peak
        free_live += 1
        free_peak = max(free_peak, free_live)
        await asyncio.sleep(0.03)
        free_live -= 1

    ids = [(await client.submit("render", {})).id for _ in range(2)]
    ids += [(await client.submit("thumbnail", {})).id for _ in range(6)]
    tasks = await _drain(client, ids, worker)

    assert free_peak > 1, "an unrelated name was held back by someone else's resource"
    assert all(t.status == "succeeded" for t in tasks.values())


async def test_two_sources_cannot_overshoot_within_one_poll(client, db_path):
    """Regression: the in-flight count only moves when a call is dispatched,
    which happens after the whole plan returns. Without the plan's own tally,
    two names sharing a resource each see its full ceiling in the same poll and
    together exceed it. Both names have work queued before the worker starts, so
    one poll draws for both."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=8, resources={"gpu": 1}
    )
    live = 0
    peak = 0

    async def hold(ctx, payload):
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        await asyncio.sleep(0.04)
        live -= 1

    worker.register("render", hold, resource="gpu")
    worker.register("compare", hold, resource="gpu")

    ids = [(await client.submit("render", {})).id for _ in range(3)]
    ids += [(await client.submit("compare", {})).id for _ in range(3)]
    tasks = await _drain(client, ids, worker)

    assert peak == 1, f"one poll drew {peak} calls against a capacity of 1"
    assert all(t.status == "succeeded" for t in tasks.values())


async def test_a_resource_composes_with_batching(client, db_path):
    """Members may batch differently — which is why a resource is a ceiling
    several sources draw down, not one source spanning their names: a source
    carries a single batch size and could not hold both."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=4, resources={"gpu": 1}
    )
    live = 0
    peak = 0
    widest = 0

    @worker.task("embed", batch=4, resource="gpu")
    async def embed(items):
        nonlocal live, peak, widest
        live += 1
        peak = max(peak, live)
        widest = max(widest, len(items))
        await asyncio.sleep(0.03)
        live -= 1

    @worker.task("render", resource="gpu")
    async def render(ctx, payload):
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        await asyncio.sleep(0.03)
        live -= 1

    ids = [(await client.submit("embed", {})).id for _ in range(8)]
    ids += [(await client.submit("render", {})).id for _ in range(2)]
    tasks = await _drain(client, ids, worker)

    assert peak == 1, f"gpu capacity is 1 but {peak} calls held it at once"
    assert widest == 4, "the batched member did not fill its batch"
    assert all(t.status == "succeeded" for t in tasks.values())


async def test_a_resource_of_its_own_caps_one_name(client, db_path):
    """The worker budget allows 8 calls; `render` has a resource nobody else
    joins, so it may only ever run one of them. That is how a single name caps
    itself now that there is no per-name `concurrency`."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=8, resources={"render": 1}
    )
    live = 0
    peak = 0

    @worker.task("render", resource="render")
    async def render(ctx, payload):
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        await asyncio.sleep(0.03)
        live -= 1

    ids = [(await client.submit("render", {})).id for _ in range(6)]
    tasks = await _drain(client, ids, worker)

    assert peak == 1, f"render's own resource is 1 but {peak} calls ran at once"
    assert all(t.status == "succeeded" for t in tasks.values())


async def test_the_units_come_back_when_a_call_fails(client, db_path):
    """A resource is refunded on every way out of a call, not just the happy
    one — otherwise a failing name leaks its capacity and wedges the rest."""
    worker = Worker.sqlite(
        db_path,
        poll_interval_ms=20,
        concurrency=4,
        retry_backoff_ms=0,
        resources={"gpu": 1},
    )
    ran = 0

    @worker.task("boom", resource="gpu")
    async def boom(ctx, payload):
        raise RuntimeError("nope")

    @worker.task("after", resource="gpu")
    async def after(ctx, payload):
        nonlocal ran
        ran += 1

    ids = [(await client.submit("boom", {}, max_attempts=1)).id for _ in range(3)]
    ids += [(await client.submit("after", {})).id for _ in range(3)]
    tasks = await _drain(client, ids, worker)

    assert ran == 3, "the failing name leaked its resource units"
    assert all(t.status == "failed" for i, t in tasks.items() if t.name == "boom")
    assert all(t.status == "succeeded" for i, t in tasks.items() if t.name == "after")


async def test_a_saturated_resource_does_not_idle_the_slots_above_it(client, db_path):
    """The configuration the README recommends for a GPU worker — more
    concurrency than the resource has capacity — with nothing submitted while it
    runs, so no store notification can paper over a missed wakeup. Each handover
    has to come from the release itself: at the default 500ms poll, waiting for
    the next poll instead makes 20 calls of 20ms take ten seconds."""
    worker = Worker.sqlite(db_path, concurrency=2, resources={"gpu": 1})

    @worker.task("render", resource="gpu")
    async def render(ctx, payload):
        await asyncio.sleep(0.02)

    ids = [(await client.submit("render", {})).id for _ in range(20)]
    started = asyncio.get_running_loop().time()
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=15.0)
    elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < 3.0, f"calls were paced by the poll interval ({elapsed:.2f}s)"


async def test_two_names_on_a_capacity_1_resource_alternate(client, db_path):
    """Regression: the order used to turn on every poll, including the ones that
    drew nothing. With a spare concurrency slot there is exactly one such poll
    per call (the resource is full), so the order turned twice per call and came
    back to where it started — `render` ran until its backlog was gone and
    `compare` did not run at all."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=2, resources={"gpu": 1}
    )
    order: list[str] = []

    def member(name: str):
        async def handler(ctx, payload):
            order.append(name)
            await asyncio.sleep(0.01)

        return handler

    for name in ("render", "compare"):
        worker.register(name, member(name), resource="gpu")

    ids = [(await client.submit("render", {})).id for _ in range(6)]
    ids += [(await client.submit("compare", {})).id for _ in range(6)]
    await _drain(client, ids, worker)

    assert order == ["render", "compare"] * 6


async def test_a_name_passed_over_keeps_its_turn_while_others_draw(client, db_path):
    """The order is "longest without a draw first", not a cursor that moves
    whenever anything is drawn: `thumbnail` takes rows on polls where the GPU is
    full, and those draws must not use up `compare`'s turn at it."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=20, concurrency=2, resources={"gpu": 1}
    )
    order: list[str] = []

    def member(name: str):
        async def handler(ctx, payload):
            order.append(name)
            await asyncio.sleep(0.025)

        return handler

    for name in ("render", "compare"):
        worker.register(name, member(name), resource="gpu")

    @worker.task("thumbnail")
    async def thumbnail(ctx, payload):
        await asyncio.sleep(0.005)

    ids = [(await client.submit("render", {})).id for _ in range(5)]
    ids += [(await client.submit("compare", {})).id for _ in range(5)]
    ids += [(await client.submit("thumbnail", {})).id for _ in range(30)]
    await _drain(client, ids, worker)

    assert order == ["render", "compare"] * 5


async def test_work_behind_a_full_resource_opens_no_claim_transaction(client, db_path):
    """Every source is waiting on the GPU, so the queued row is not claimable by
    this worker and the read-only probe has to say so: a transaction per poll to
    draw nothing is a write lock taken on SQLite, and on Postgres a
    recover_leases plus one statement per name, for the whole of every call."""
    sessions = 0

    class Counting(SQLiteStore):
        async def claim_session(self, *, plan, **kwargs):
            async def counted(claim, heads):
                nonlocal sessions
                sessions += 1
                return await plan(claim, heads)

            return await super().claim_session(plan=counted, **kwargs)

    worker = Worker(
        Counting(db_path),
        ["default"],
        poll_interval_ms=5,
        concurrency=2,
        resources={"gpu": 1},
    )

    @worker.task("render", resource="gpu")
    async def render(ctx, payload):
        await asyncio.sleep(0.15)

    ids = [(await client.submit("render", {})).id for _ in range(2)]
    try:
        await _drain(client, ids, worker)
    finally:
        await worker.close()

    # One transaction per call, where every poll that found the resource full
    # used to open another.
    assert sessions == 2


async def test_a_handler_registered_during_a_claim_keeps_its_resource_ceiling(client, db_path):
    """Registering replaces the worker's draws. A claim that was in flight
    when that happened used to put its old draw back beside the new ones, and
    the old one knew nothing of the resource the name had just been given."""
    live = peak = 0

    async def render(ctx, payload):
        nonlocal live, peak
        if payload.get("early"):
            # Claimed before the name had a resource, so it holds no unit of one.
            return
        live += 1
        peak = max(peak, live)
        await asyncio.sleep(0.1)
        live -= 1

    class RegistersMidClaim(SQLiteStore):
        done = False

        async def claim_session(self, *, plan, **kwargs):
            async def during(claim, heads):
                async def claiming(names, limit):
                    rows = await claim(names, limit)
                    if rows and not self.done:
                        self.done = True
                        worker.register("render", render, resource="gpu")
                    return rows

                return await plan(claiming, heads)

            return await super().claim_session(plan=during, **kwargs)

    store = RegistersMidClaim(db_path)
    worker = Worker(
        store, ["default"], poll_interval_ms=10, concurrency=4, resources={"gpu": 1}
    )
    worker.register("render", render)

    ids = [(await client.submit("render", {"early": True})).id]
    try:
        async with worker.background():
            await wait_for(lambda: _is(store.done), timeout_s=5.0)
            ids += [(await client.submit("render", {})).id for _ in range(3)]
            await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)
    finally:
        await worker.close()

    assert peak == 1


async def test_what_a_claim_took_runs_under_the_registration_it_was_drawn_with(
    client, db_path
):
    """The draw was sized for one batch of four on a resource with room for
    one call. Split by a registration made while it was in flight — the same
    name, no batch — its rows became four calls on that resource."""
    live = peak = 0
    batches: list[int] = []

    async def hold():
        nonlocal live, peak
        live += 1
        peak = max(peak, live)
        await asyncio.sleep(0.1)
        live -= 1

    async def batched(items):
        batches.append(len(items))
        await hold()

    async def single(ctx):
        await hold()

    class RegistersMidClaim(SQLiteStore):
        done = False

        async def claim_session(self, *, plan, **kwargs):
            async def during(claim, heads):
                async def claiming(names, limit):
                    rows = await claim(names, limit)
                    if rows and not self.done:
                        self.done = True
                        worker.register("render", single, resource="gpu")
                    return rows

                return await plan(claiming, heads)

            return await super().claim_session(plan=during, **kwargs)

    store = RegistersMidClaim(db_path)
    worker = Worker(
        store, ["default"], poll_interval_ms=10, concurrency=4, resources={"gpu": 1}
    )
    worker.register("render", batched, batch=4, resource="gpu")

    ids = [(await client.submit("render", {})).id for _ in range(6)]
    try:
        async with worker.background():
            await wait_for(lambda: all_terminal(client, ids), timeout_s=5.0)
    finally:
        await worker.close()

    assert await all_terminal(client, ids)
    # The four the first claim took ran as the batch they were drawn as; the
    # two left went one at a time to the handler registered since.
    assert batches == [4]
    assert peak == 1


async def _is(value: bool) -> bool:
    return value


async def test_an_undeclared_resource_is_rejected_at_registration(db_path):
    """A typo would otherwise read as an unbounded resource — silently removing
    the ceiling the caller asked for, which is the whole point of the option."""
    worker = Worker.sqlite(db_path, resources={"gpu": 1})

    with pytest.raises(ValueError, match="gpu"):
        worker.register("render", lambda ctx, payload: None, resource="gpü")


async def test_a_resource_capacity_below_one_is_rejected(db_path):
    with pytest.raises(ValueError, match="must be >= 1"):
        Worker.sqlite(db_path, resources={"gpu": 0})


async def test_release_wakes_the_worker_before_the_next_poll(client, db_path):
    """A resource freeing up is a local event no store notification covers, so
    the worker has to notice it itself: with a 5s poll interval, two calls
    through a capacity-1 resource must still hand over immediately."""
    worker = Worker.sqlite(
        db_path, poll_interval_ms=5_000, concurrency=4, resources={"gpu": 1}
    )

    @worker.task("render", resource="gpu")
    async def render(ctx, payload):
        await asyncio.sleep(0.02)

    ids = [(await client.submit("render", {})).id for _ in range(2)]
    started = asyncio.get_running_loop().time()
    await _drain(client, ids, worker)
    elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < 1.0, f"handover waited for the poll interval ({elapsed:.2f}s)"
