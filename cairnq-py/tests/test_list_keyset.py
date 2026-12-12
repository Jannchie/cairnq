"""`list` is newest first by id, and pages by cursor.

It used to order by `created_at_ms`, which nothing indexes, and page by `offset`
— so every call sorted the table to return a hundred rows, a deep page read and
discarded everything before it, and a task submitted between two pages shifted
the next one by a row. An id is a ULID, time-ordered and already indexed as the
primary key; `before_id` continues from the last task of the previous page.

The statement's plan is pinned in test_query_plans.py, and the cursor's
semantics for both SDKs in the list_keyset scenario. What is here is paging
through a real store on each backend — including that the database's own
ordering of ids is the one the ids were minted in, which on Postgres depends on
a collation no scenario with three tasks would exercise.

Mirrors cairnq-node/test/list-keyset.test.ts.
"""

from __future__ import annotations

import asyncio

from cairnq.store.base import specialize


async def _submit_many(client, count: int, name=lambda i: "job") -> list[str]:
    """Submit `count` tasks and return their ids, newest first."""
    ids = [(await client.submit(name(i), {"i": i})).id for i in range(count)]
    # Byte order is the order ULIDs are minted to sort in; several of these
    # share a millisecond, so this is not simply submission order reversed.
    return sorted(ids, reverse=True)


async def _pages(client, limit: int = 10, **filters) -> list[list[str]]:
    """Every page of a listing, following the cursor until one comes back empty."""
    out: list[list[str]] = []
    before_id = None
    for _ in range(100):
        page = await client.list(limit=limit, before_id=before_id, **filters)
        if not page:
            return out
        out.append([t.id for t in page])
        before_id = page[-1].id
    raise AssertionError("paging never reached an empty page")


async def test_list_is_newest_first(backend):
    client = await backend.client()
    order = []
    for i in range(4):
        order.append((await client.submit("job", {"i": i})).id)
        await asyncio.sleep(0.005)  # a millisecond of their own each
    assert [t.id for t in await client.list()] == order[::-1]


async def test_tasks_sharing_a_millisecond_are_ordered_by_id(backend):
    client = await backend.client()
    ids = await _submit_many(client, 40)
    assert [t.id for t in await client.list()] == ids


async def test_before_id_pages_through_every_task_exactly_once(backend):
    client = await backend.client()
    ids = await _submit_many(client, 25)
    got = await _pages(client, limit=10)
    assert [len(p) for p in got] == [10, 10, 5]
    assert [i for p in got for i in p] == ids


async def test_tasks_submitted_between_two_pages_do_not_shift_the_next(backend):
    client = await backend.client()
    ids = await _submit_many(client, 6)
    first = await client.list(limit=3)
    assert [t.id for t in first] == ids[:3]

    # offset=3 would now return rows the first page already showed.
    await asyncio.sleep(0.005)
    await _submit_many(client, 3)
    second = await client.list(limit=3, before_id=first[-1].id)
    assert [t.id for t in second] == ids[3:]


async def test_the_cursor_applies_together_with_a_filter(backend):
    client = await backend.client()
    ids = await _submit_many(client, 20, lambda i: "odd" if i % 2 else "even")
    odd = {t.id for t in await client.list(name="odd")}
    assert len(odd) == 10

    got = await _pages(client, limit=4, name="odd")
    assert [len(p) for p in got] == [4, 4, 2]
    assert [i for p in got for i in p] == [i for i in ids if i in odd]


async def test_a_cursor_whose_task_is_gone_is_still_a_position(backend):
    client = await backend.client()
    ids = await _submit_many(client, 5)
    await client.cancel(ids[1])
    await asyncio.sleep(0.005)  # purge takes what completed BEFORE now, to the ms
    assert await client.purge(older_than_ms=0) == [ids[1]]

    rest = await client.list(before_id=ids[1])
    assert [t.id for t in rest] == ids[2:]


async def test_nothing_is_listed_before_the_oldest_task(backend):
    client = await backend.client()
    ids = await _submit_many(client, 3)
    assert await client.list(before_id=ids[-1]) == []


async def test_offset_is_still_honoured_alone_and_after_a_cursor(backend):
    client = await backend.client()
    ids = await _submit_many(client, 8)
    assert [t.id for t in await client.list(limit=3, offset=2)] == ids[2:5]
    listed = await client.list(limit=2, offset=1, before_id=ids[2])
    assert [t.id for t in listed] == ids[4:6]


def test_specialize_rewrites_a_supplied_cursor_to_a_plain_range():
    """The optional form cannot seek: planned before the cursor has a value, it
    is a per-row check on a scan from the top. Supplied, it must become the
    range the scan starts from — and left alone when it is not."""
    sql = (
        "select * from t where (:name is null or name = :name)"
        " and (:before_id::text is null or id < :before_id) order by id desc"
    )
    assert specialize(sql, {"name": None, "before_id": None}) == sql
    assert specialize(sql, {"name": None, "before_id": "x"}) == (
        "select * from t where (:name is null or name = :name)"
        " and id < :before_id order by id desc"
    )
    assert specialize(sql, {"name": "n", "before_id": "x"}) == (
        "select * from t where name = :name and id < :before_id order by id desc"
    )
