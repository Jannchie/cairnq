"""Concurrent cold start. The migration path takes a write lock and re-checks
whether a migration is applied *inside* it, so two processes opening the same
fresh database can't both decide it is unapplied and both run it. The other
migration tests only cover the sequential cases, which would pass even without
the lock."""

from __future__ import annotations

import asyncio
import os
import sqlite3

import pytest

from cairnq import CairnQ
from cairnq._sql import load_migrations

PG_DSN = os.environ.get("CAIRNQ_TEST_PG_DSN")


async def test_concurrent_cold_start_applies_each_migration_once(db_path):
    # Separate clients means separate SQLite connections, so they contend on the
    # database file exactly as separate processes would.
    clients = [CairnQ.sqlite(db_path) for _ in range(4)]
    try:
        # Bounded so a regression that reintroduces contention fails the test
        # instead of hanging the suite.
        await asyncio.wait_for(asyncio.gather(*(c.connect() for c in clients)), timeout=30)
    finally:
        await asyncio.gather(*(c.close() for c in clients), return_exceptions=True)

    conn = sqlite3.connect(db_path)
    try:
        rows = list(conn.execute("select name, count(*) from cairnq_migrations group by name"))
    finally:
        conn.close()

    # What each migration *does* is test_migrations.py's job; this one only cares
    # that concurrency didn't make any of them run twice.
    assert {name for name, _ in rows} == {name for name, _ in load_migrations("sqlite")}
    assert all(count == 1 for _, count in rows), f"a migration ran more than once: {rows}"


async def test_concurrent_cold_start_leaves_a_usable_store(db_path):
    clients = [CairnQ.sqlite(db_path) for _ in range(4)]
    await asyncio.gather(*(c.connect() for c in clients))
    try:
        tasks = await asyncio.gather(*(c.submit("job", {"i": i}) for i, c in enumerate(clients)))
        assert len({t.id for t in tasks}) == len(clients)
    finally:
        await asyncio.gather(*(c.close() for c in clients), return_exceptions=True)


@pytest.mark.skipif(not PG_DSN, reason="set CAIRNQ_TEST_PG_DSN to run live PG tests")
@pytest.mark.parametrize("schema", [None, "cairnq_cold"], ids=["default-schema", "own-schema"])
async def test_concurrent_cold_start_on_an_empty_postgres_database(schema):
    """An API and its workers starting together on a database nothing has ever
    connected to. Before the cold-start lock, `create table if not exists` for the
    migration ledger raced: the losers failed on the catalog's unique index and
    their connect() raised — 13 runs of 40 with eight processes. With `schema`,
    `create schema if not exists` loses the same race one step earlier.

    Each client has a pool of its own, so they contend exactly as separate
    processes would. Several rounds, because one round can get lucky."""
    import asyncpg
    from urllib.parse import urlparse, urlunparse

    database = "cairnq_cold_start"
    dsn = urlunparse(urlparse(PG_DSN)._replace(path=f"/{database}"))

    async def recreate() -> None:
        admin = await asyncpg.connect(PG_DSN)
        try:
            await admin.execute(f"drop database if exists {database} with (force)")
            await admin.execute(f"create database {database}")
        finally:
            await admin.close()

    try:
        for _ in range(4):
            await recreate()
            clients = [CairnQ.postgres(dsn, schema=schema) for _ in range(8)]
            try:
                await asyncio.wait_for(
                    asyncio.gather(*(c.connect() for c in clients)), timeout=60
                )
                task = await clients[0].submit("job", {"v": 1})
                assert (await clients[-1].get(task.id)).payload == {"v": 1}
            finally:
                await asyncio.gather(*(c.close() for c in clients), return_exceptions=True)

            probe = await asyncpg.connect(dsn)
            try:
                table = f'"{schema}".cairnq_migrations' if schema else "cairnq_migrations"
                rows = await probe.fetch(f"select name from {table}")
            finally:
                await probe.close()
            assert sorted(r["name"] for r in rows) == [
                name for name, _ in load_migrations("postgres")
            ]
    finally:
        admin = await asyncpg.connect(PG_DSN)
        try:
            await admin.execute(f"drop database if exists {database} with (force)")
        finally:
            await admin.close()
