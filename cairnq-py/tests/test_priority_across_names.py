"""Priority across names that draw separately.

A name that sets `batch` or joins a `resource` claims in a draw of its own, and
`priority` used to order rows only inside one draw — so giving a name a resource
quietly stopped its priority from meaning anything against the other names on
that resource. The worker now asks each name for the priority of its first due
task before drawing, and serves the highest first.

Both dialects: the read behind it (`claim_heads`) is a statement per dialect and
shares nothing between them but its intent.
"""

from __future__ import annotations

import asyncio

from .helpers import all_terminal, wait_for


async def _drain(client, ids, worker):
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=10.0)


def _recorder(worker, order: list[str], names, **opts):
    def member(name: str):
        async def handler(ctx, payload):
            order.append(name)
            await asyncio.sleep(0.01)

        return handler

    for name in names:
        worker.register(name, member(name), **opts)


async def test_the_higher_priority_name_draws_first_on_a_shared_resource(backend):
    """The case behind it: queries and ingestion on one GPU. Taking turns would
    put a query behind an ingest call every other time."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=2, resources={"gpu": 1})
    order: list[str] = []
    _recorder(worker, order, ("ingest", "query"), resource="gpu")

    ids = [(await client.submit("ingest", {})).id for _ in range(5)]
    ids += [(await client.submit("query", {}, priority=10)).id for _ in range(3)]
    await _drain(client, ids, worker)

    assert order == ["query"] * 3 + ["ingest"] * 5


async def test_names_at_one_priority_still_take_turns(backend):
    """Priority decides first; among equals it is still the name that has waited
    longest, so a deep backlog on one name cannot starve another."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=2, resources={"gpu": 1})
    order: list[str] = []
    _recorder(worker, order, ("ingest", "query"), resource="gpu")

    ids = [(await client.submit("ingest", {}, priority=3)).id for _ in range(4)]
    ids += [(await client.submit("query", {}, priority=3)).id for _ in range(4)]
    await _drain(client, ids, worker)

    assert order == ["ingest", "query"] * 4


async def test_names_take_turns_call_by_call_when_several_start_in_one_poll(backend):
    """Three units, so a poll starts three calls: A, B, A. The turn then has to
    pass to B — whoever was served last waits longest — and the next poll go
    B, A, B. Ordered by who was served first instead, every poll began with A
    again and A took two starts in three for as long as both had work."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=3, resources={"gpu": 3})
    order: list[str] = []
    _recorder(worker, order, ("ingest", "query"), resource="gpu")

    ids = [(await client.submit("ingest", {}, priority=3)).id for _ in range(6)]
    ids += [(await client.submit("query", {}, priority=3)).id for _ in range(6)]
    await _drain(client, ids, worker)

    # However the twelve fall into polls, the starts alternate.
    assert order == ["ingest", "query"] * 6


async def test_priority_decides_between_names_sharing_only_the_worker_budget(backend):
    """No resource involved: two batched names and one call slot. The slot is
    what they compete for, and priority decides that too."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=1)
    order: list[str] = []

    def member(name: str):
        async def handler(items):
            order.append(name)
            await asyncio.sleep(0.01)

        return handler

    for name in ("embed", "report"):
        worker.register(name, member(name), batch=2)

    ids = [(await client.submit("embed", {})).id for _ in range(4)]
    ids += [(await client.submit("report", {}, priority=5)).id for _ in range(2)]
    await _drain(client, ids, worker)

    assert order == ["report", "embed", "embed"]


async def test_a_name_does_not_carry_its_backlog_past_another_names_priority(backend):
    """Two units free at once. The name with the highest head must not take
    both: what stands behind its head is a backlog at 0, and the other name
    has work at 5."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=4, resources={"gpu": 2})
    order: list[int] = []

    async def handler(ctx, payload):
        order.append(payload["priority"])
        await asyncio.sleep(0.05)

    for name in ("query", "ingest"):
        worker.register(name, handler, resource="gpu")

    ids = []
    for name, priority in (("query", 10), ("query", 0), ("query", 0), ("ingest", 5), ("ingest", 5)):
        ids.append((await client.submit(name, {"priority": priority}, priority=priority)).id)
    await _drain(client, ids, worker)

    assert order == [10, 5, 5, 0, 0]


async def test_priority_orders_calls_and_a_batch_fills_from_its_own_name(backend):
    """With batches, what priority orders is the calls: the next call goes to
    the name whose first due task ranks highest. A batch is filled from its
    own name, so the task at 10 brings one at 0 along — and no more than
    that one call's worth."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=2)
    order: list[str] = []

    def member(name: str):
        async def handler(items):
            order.append(name)
            await asyncio.sleep(0.05)

        return handler

    for name in ("embed", "report"):
        worker.register(name, member(name), batch=2)

    ids = [(await client.submit("embed", {}, priority=10)).id]
    ids += [(await client.submit("embed", {})).id for _ in range(3)]
    ids += [(await client.submit("report", {}, priority=5)).id for _ in range(4)]
    await _drain(client, ids, worker)

    assert order == ["embed", "report", "report", "embed"]


async def test_a_task_that_is_not_due_does_not_lend_its_priority(backend):
    """The head is the first row a draw would *take*. A delayed task outranks
    nothing until it is due, however high its priority."""
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, concurrency=2, resources={"gpu": 1})
    order: list[str] = []
    _recorder(worker, order, ("ingest", "query"), resource="gpu")

    later = await client.submit("query", {}, priority=10, delay_ms=60_000)
    await client.submit("query", {})
    ids = [(await client.submit("ingest", {}, priority=1)).id for _ in range(3)]
    async with worker.background():
        await wait_for(lambda: all_terminal(client, ids), timeout_s=10.0)
        await wait_for(lambda: len(order) == 4, timeout_s=5.0)

    assert order == ["ingest"] * 3 + ["query"]
    assert (await client.get(later.id)).status == "queued"


async def test_the_head_is_read_across_every_queue_the_worker_watches(backend):
    client = await backend.client()
    worker = backend.worker(
        queues=["bulk", "live"], poll_interval_ms=20, concurrency=2, resources={"gpu": 1}
    )
    order: list[str] = []
    _recorder(worker, order, ("ingest", "query"), resource="gpu")

    ids = [(await client.submit("ingest", {}, queue="bulk")).id for _ in range(3)]
    ids += [
        (await client.submit("query", {}, queue="live", priority=10)).id
        for _ in range(2)
    ]
    await _drain(client, ids, worker)

    assert order == ["query"] * 2 + ["ingest"] * 3
