"""What the planner actually does with the canonical statements.

The protocol's SQL carries a lot of reasoning about index use — 0008 measured a
claim's ORDER BY being served from the index, recover_leases.sql says in so many
words "do not simplify this away", queue_depth.sql exists to be bounded. All of
that is enforced by comment today: a change that keeps the results correct and
silently loses the index passes every other test in both suites.

These pin the PLAN. They run the real statement text through EXPLAIN QUERY PLAN
against a real migrated database, so a statement that stops using its index fails
here rather than in someone's production.

Two rules of thumb for reading a failure:

- "USE TEMP B-TREE FOR ORDER BY" means the ORDER BY is no longer served by the
  index, so LIMIT can no longer stop early and the cost grows with the backlog.
- A plan naming a different index than the one asserted is usually a predicate
  that stopped being indexable, not a planner whim. The commonest cause is an
  optional `(:p is null or col = :p)` filter, which SQLite must plan for both
  branches because it plans before parameters have values. That is why purge and
  claim both ship equality specializations.

Not every plan lives here. `claim`'s belongs to test_claim_due_order.py, which
pins it next to the ordering behaviour 0008 changed, and `recover_leases`' to
test_planner_statistics.py, which pins it next to the ANALYZE that makes the
planner choose it — in both cases the plan is one assertion in a larger argument
and moving it here would separate it from its reason. What is here is what had
no home.

SQLite only: EXPLAIN output is dialect-specific, and the Postgres side has no
server to run against outside CI. The two dialects' statements differ only in
their filters' spelling, so what is pinned here is the shape both were designed
around.
"""

from __future__ import annotations

import shutil
import sqlite3

import pytest

from cairnq import CairnQ
from cairnq._sql import load_statements
from cairnq.store.base import specialize

STATEMENTS = load_statements("sqlite")
#: Enough rows, spread over several queues and statuses, that the planner
#: prefers an index to a scan and ANALYZE has something to measure.
ROWS = 4_000


@pytest.fixture(scope="module")
def planned(tmp_path_factory):
    """A migrated database with a realistic spread of rows, and a plain sqlite3
    connection to ask EXPLAIN QUERY PLAN through."""
    import asyncio

    path = str(tmp_path_factory.mktemp("plans") / "t.db")

    async def migrate():
        async with CairnQ.sqlite(path):
            pass

    asyncio.run(migrate())

    conn = sqlite3.connect(path)
    queues = ("default", "rpc", "jobs")
    statuses = ("queued", "running", "succeeded", "failed")
    conn.executemany(
        "insert into cairnq_tasks (id,name,queue,status,payload,priority,run_at_ms,"
        "worker_id,lease_until_ms,attempt,max_attempts,created_at_ms,updated_at_ms,"
        "completed_at_ms,root_id,correlation_id) values (?,?,?,?,'{}',0,?,null,?,0,3,?,?,?,?,?)",
        [
            (
                f"id{i}",
                f"job{i % 5}",
                queues[i % len(queues)],
                statuses[i % len(statuses)],
                i,
                i if statuses[i % len(statuses)] == "running" else None,
                i,
                i,
                i,
                # Spread over enough distinct values that ANALYZE reports the
                # index as selective. All-NULL columns make it useless and the
                # planner correctly ignores it — which would test the fixture,
                # not the statement.
                f"r{i % 50}",
                f"c{i % 50}",
            )
            for i in range(ROWS)
        ],
    )
    conn.commit()
    conn.execute("analyze")
    yield conn
    conn.close()


def _copy_of(planned: sqlite3.Connection, path: str) -> sqlite3.Connection:
    """A copy of `planned`'s database, opened. The rows are checkpointed into
    the main file first: the database is in WAL mode, and a copy of the file
    alone is the schema with whatever the log had not yet handed over missing
    — every row and every statistic, when this was first written."""
    source = planned.execute("pragma database_list").fetchone()[2]
    planned.execute("pragma wal_checkpoint(truncate)").fetchall()
    shutil.copyfile(source, path)
    conn = sqlite3.connect(path)
    rows = "select count(*) from cairnq_tasks"
    assert conn.execute(rows).fetchone() == planned.execute(rows).fetchone()
    assert conn.execute("select count(*) from sqlite_stat1").fetchone()[0] > 0
    return conn


@pytest.fixture(scope="module")
def planned_blind(planned, tmp_path_factory):
    """The same rows with no statistics at all — what the planner has on a
    database nothing has analyzed yet, where it guesses a filter's selectivity
    instead of reading it. A statement whose plan must not depend on the
    planner's knowledge is asked through both."""
    path = str(tmp_path_factory.mktemp("plans-blind") / "t.db")
    conn = _copy_of(planned, path)
    conn.execute("delete from sqlite_stat1")
    conn.commit()
    conn.close()
    # Statistics are read when a connection loads the schema, so only a new
    # connection plans without them.
    conn = sqlite3.connect(path)
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def planned_sparse_chains(planned, tmp_path_factory):
    """The same rows with `correlation_id` as it is in use: NULL on nearly every
    task, a value on the few that belong to a chain. The statistics average the
    NULLs in, so the planner believes one value matches hundreds of rows and
    prices the chain's index accordingly — the case `planned`, which gives
    every row a value, cannot show."""
    path = str(tmp_path_factory.mktemp("plans-sparse") / "t.db")
    conn = _copy_of(planned, path)
    conn.execute("update cairnq_tasks set correlation_id = null where rowid % 200 != 0")
    conn.commit()
    conn.execute("analyze")
    conn.commit()
    conn.close()
    conn = sqlite3.connect(path)
    yield conn
    conn.close()


def plan(conn: sqlite3.Connection, statement: str, params: dict) -> str:
    """The planner's own description of how it will run this statement — for the
    text the store would actually submit, which is `specialize`'s output and not
    the file's. Asking about the file would test something no caller ever runs."""
    sql = specialize(STATEMENTS[statement], params)
    return " | ".join(r[3] for r in conn.execute("explain query plan " + sql, params))


PURGE_BASE = {"before_ms": 10**12, "queue": None, "status": None, "name": None, "limit": 100}
LIST_BASE = {
    "status": None, "queue": None, "name": None,
    "root_id": None, "correlation_id": None, "limit": 50, "offset": 0,
    "before_id": None,
}

# Every filtered shape these two statements can be asked for, and the index it
# must reach. Unfiltered they are meant to scan; filtered, the whole point is to
# read only the matching range instead of the table.
FILTERED_CASES = [
    ("purge", {"status": "succeeded"}, "cairnq_tasks_status_completed_idx", PURGE_BASE),
    ("purge", {"queue": "rpc"}, "cairnq_tasks_queue_completed_idx", PURGE_BASE),
    ("purge", {"queue": "rpc", "status": "succeeded"},
     "cairnq_tasks_queue_completed_idx", PURGE_BASE),
    # list's filters are the oldest instance of the same defect: migration 0001
    # shipped an index for each and none was read until specialize existed.
    ("list", {"root_id": "r7"}, "cairnq_tasks_root_idx", LIST_BASE),
    ("list", {"correlation_id": "c7"}, "cairnq_tasks_correlation_idx", LIST_BASE),
    ("list", {"name": "job1"}, "cairnq_tasks_name_idx", LIST_BASE),
    ("list", {"queue": "rpc"}, "cairnq_tasks_queue_id_idx", LIST_BASE),
    ("list", {"status": "failed"}, "cairnq_tasks_status_id_idx", LIST_BASE),
]


@pytest.mark.parametrize(
    "statement,filters,index,base",
    FILTERED_CASES,
    ids=[f"{c[0]}:{'+'.join(c[1])}" for c in FILTERED_CASES],
)
def test_a_filtered_statement_reaches_its_index(planned, statement, filters, index, base):
    got = plan(planned, statement, {**base, **filters})
    assert index in got, f"{statement} {filters} no longer reads {index}: {got}"
    assert "SCAN cairnq_tasks" not in got, (
        f"{statement} {filters} reads the whole table, so the filter buys nothing: {got}"
    )


#: The primary key's index — what `order by id` is read from.
PRIMARY_KEY = "sqlite_autoindex_cairnq_tasks_1"


def test_list_unfiltered_reads_newest_first_from_the_primary_key(planned):
    """The first page of everything must cost its `limit`, not the table: read
    in id order from the primary key, with no sort for LIMIT to wait behind.
    Ordered by created_at_ms, which nothing indexes, this was a full sort."""
    got = plan(planned, "list", LIST_BASE)
    assert PRIMARY_KEY in got, got
    assert "TEMP B-TREE" not in got, f"list now sorts instead of reading in order: {got}"


def test_list_cursor_seeks_instead_of_walking_to_its_page(planned):
    """A page after the first starts AT the cursor. In its optional form the
    cursor is only a per-row check on a scan from the newest task down, which is
    what `offset` cost and what the cursor exists to avoid."""
    got = plan(planned, "list", {**LIST_BASE, "before_id": "id2000"})
    assert f"{PRIMARY_KEY} (id<?)" in got, f"the cursor is no longer a range on the key: {got}"
    assert "TEMP B-TREE" not in got, f"a cursor page now sorts: {got}"


#: list's three attribute filters, and the index migration 0014 gives each:
#: the filter's column, then the id the result is ordered by.
LIST_ORDER_INDEXES = [
    ("status", "failed", "cairnq_tasks_status_id_idx"),
    ("queue", "rpc", "cairnq_tasks_queue_id_idx"),
    ("name", "job1", "cairnq_tasks_name_idx"),
]


@pytest.mark.parametrize("statistics", ["current", "none"])
@pytest.mark.parametrize(
    "column,value,index", LIST_ORDER_INDEXES, ids=[c[0] for c in LIST_ORDER_INDEXES]
)
def test_list_reads_one_filter_in_order_from_its_own_index(
    request, statistics, column, value, index
):
    """A list filtered by status, queue or name must cost its `limit` whether
    the value is on every row or on ten, and whatever the planner knows.

    With an index on the filter's column alone there were two plans, each
    one pass over the table in its own bad case: read what the filter
    matches and sort it (bad when it matches most rows), or walk the primary
    key and discard what does not match (bad when it matches few). Which one
    ran depended on the SQLite version and on its statistics — 3.45 walked
    the key for a status one row in two thousand had. An index of (column,
    id) leaves nothing to choose: the rows are found and already in order,
    and a cursor is a range inside the filter's own entries."""
    conn = request.getfixturevalue("planned" if statistics == "current" else "planned_blind")
    first = plan(conn, "list", {**LIST_BASE, column: value})
    assert f"{index} ({column}=?)" in first, first
    assert "TEMP B-TREE" not in first, f"list by {column} sorts what it matched: {first}"

    after = plan(conn, "list", {**LIST_BASE, column: value, "before_id": "id2000"})
    assert f"{index} ({column}=? AND id<?)" in after, (
        f"a cursor page by {column} no longer starts at the cursor: {after}"
    )
    assert "TEMP B-TREE" not in after, f"a cursor page by {column} sorts: {after}"


@pytest.mark.parametrize(
    "filters,index",
    [({"root_id": "r7"}, "cairnq_tasks_root_idx"),
     ({"correlation_id": "c7"}, "cairnq_tasks_correlation_idx")],
    ids=["root_id", "correlation_id"],
)
def test_list_chain_query_keeps_its_index_under_a_cursor(planned, filters, index):
    """A chain's tasks are a handful among everything: paging through them must
    keep seeking the chain's index and sort that handful, not walk the primary
    key filtering for them."""
    got = plan(planned, "list", {**LIST_BASE, **filters, "before_id": "id2000"})
    assert index in got, f"list {filters} with a cursor no longer reads {index}: {got}"


def test_list_by_correlation_id_pages_inside_the_chain_when_most_tasks_have_none(
    planned_sparse_chains,
):
    """Most tasks have no `correlation_id`, and the planner's average for the
    column counts them: on an index of the column alone it took a chain for
    thousands of rows and, given a cursor, walked the primary key filtering for
    it instead — every task older than the cursor, for a page of a few. With
    the id in the index the cursor is a range inside the chain's own entries,
    and no estimate is involved."""
    conn = planned_sparse_chains
    index = "cairnq_tasks_correlation_idx"
    first = plan(conn, "list", {**LIST_BASE, "correlation_id": "c0"})
    assert f"{index} (correlation_id=?)" in first, first
    assert "TEMP B-TREE" not in first, first

    after = plan(conn, "list", {**LIST_BASE, "correlation_id": "c0", "before_id": "id2000"})
    assert f"{index} (correlation_id=? AND id<?)" in after, (
        f"a cursor page of a chain no longer starts at the cursor: {after}"
    )
    assert "TEMP B-TREE" not in after, after


def test_purge_unfiltered_reads_in_completion_order(planned):
    """The bounded-sweep property: `limit` can only stop early if the ORDER BY is
    served by the index rather than by a sort over everything past the cutoff."""
    got = plan(planned, "purge", PURGE_BASE)
    assert "cairnq_tasks_completed_idx" in got, got
    assert "TEMP B-TREE" not in got, f"purge now sorts instead of reading in order: {got}"


def test_claim_heads_probes_each_name_in_claim_order(planned):
    """claim_heads runs inside the claim transaction on every poll that has more
    than one draw to order, so it must cost a probe per (queue, name), not a
    pass over the backlog: the name index read in claim order, stopping at the
    first due row, with no sort in front of it."""
    got = plan(
        planned,
        "claim_heads",
        {"queues": '["default","rpc"]', "names": '["job1","job2"]', "now_ms": 10**12},
    )
    assert "cairnq_tasks_claim_name_idx" in got, got
    assert "SCAN t" not in got and "SCAN cairnq_tasks" not in got, (
        f"claim_heads now reads the whole table: {got}"
    )
    assert "TEMP B-TREE FOR ORDER BY" not in got, (
        f"claim_heads sorts a name's backlog to find its head: {got}"
    )


def test_queue_depth_stays_bounded(planned):
    """queue_depth exists to be affordable to ask often: it must read at most
    :max_depth index entries, never count the whole backlog."""
    got = plan(planned, "queue_depth", {"queue": "default", "max_depth": 100})
    # Either claim index serves it — both lead with (queue, status), and which one
    # SQLite picks as the cheaper cover is not the property worth pinning. That
    # the probe is a SEARCH on that prefix rather than a scan of the table is.
    assert "cairnq_tasks_claim" in got, got
    assert "SCAN cairnq_tasks" not in got, f"queue_depth now scans the table: {got}"


def test_deleting_a_task_finds_its_keys_by_index(planned):
    """`on delete cascade` makes every deleted task look up its key rows by
    `task_id`. SQLite does not index the referencing side of a foreign key
    itself, and neither does Postgres, so without migration 0011 each task purge
    removes costs one full read of the key table — 5.25s to purge 1000 tasks
    behind 100k keys, against 0.006s with the index.

    EXPLAIN does not show the cascade, so this asks about the lookup it runs."""
    got = " | ".join(
        r[3]
        for r in planned.execute(
            "explain query plan select 1 from cairnq_task_keys where task_id = ?", ("id1",)
        )
    )
    assert "cairnq_task_keys_task_idx" in got, got
    assert "SCAN cairnq_task_keys" not in got, f"the cascade reads every key: {got}"


def test_expiring_queued_tasks_reads_only_rows_with_a_deadline(planned):
    """expire_queued runs in every claim transaction, deadlines in use or not. It
    has to cost nothing when no task carries one — which is every installation
    until someone passes `expires_in_ms` — so it must read migration 0012's
    partial index, which holds only queued rows that have a deadline, and never
    walk the queued backlog looking for them."""
    got = plan(planned, "expire_queued", {"now_ms": 10**12, "expired_error": "{}"})
    assert "cairnq_tasks_expiry_idx" in got, got
    assert "SCAN cairnq_tasks" not in got, f"expire_queued scans the table: {got}"
