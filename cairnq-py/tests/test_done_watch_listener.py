"""A watch opened while the LISTEN subscription is still coming up. Whatever
finishes in that time notifies nobody, so once the listener is there the watch's
first wait must not sleep on its word: it returns at once and the status is read
again. Needs no Postgres — the listener policy runs off the executor the store
is given.

Mirrors cairnq-node/test/done-watch-listener.test.ts.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from .conftest import FakeExecutor
from .helpers import wait_for


async def test_does_not_sleep_on_a_listener_that_came_up_after_the_watch_was_opened():
    pytest.importorskip("asyncpg")
    from cairnq.store.postgres import PostgresStore

    gate = asyncio.Event()
    subscribed = False

    async def listen(_channels, _on_notify, _on_close):
        nonlocal subscribed
        await gate.wait()
        subscribed = True
        return lambda: None

    store = PostgresStore(FakeExecutor(listen=listen))
    watch = store.task_done_watch("t1")
    gate.set()
    await wait_for(lambda: subscribed)
    await asyncio.sleep(0.02)  # the store takes the subscription
    assert subscribed

    started = time.monotonic()
    await watch.wait(5_000)
    assert time.monotonic() - started < 1

    # That was the one early return: with the listener up, the next wait sleeps.
    again = time.monotonic()
    await watch.wait(150)
    assert time.monotonic() - again >= 0.1

    watch.close()
    await store.close()
