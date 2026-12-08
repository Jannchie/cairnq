"""The task context a sync handler receives.

A sync handler runs on a worker thread (see `_call` in worker.py), and every
method of `TaskContext` is a coroutine bound to the worker's event loop — which a
thread cannot await. Handing such a handler the async context left it able to
read the payload and nothing else: no progress, no cancel check, no per-task
settlement in a batch.

`SyncTaskContext` is the same context with the same names, and methods that
block: each one runs its async twin on the worker's loop and returns what it
returned (or raises what it raised). Which of the two a handler gets is decided
by what the handler is, once, at registration — not guessed per call from the
thread a method happens to run on.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import functools
import inspect
import threading
from collections.abc import Callable, Coroutine
from typing import Any

from .context import TaskContext
from .models import Task

# How often a blocked call looks up to see whether the loop it is waiting on has
# gone away. Only the failure path waits this long: a call that completes wakes
# its caller at once.
_LOOP_CHECK_S = 0.5


class SyncTaskContext:
    """`TaskContext` for a handler that is a plain function.

    Read-only members (`payload`, `attempt`, `task_id`, `lost_lease`,
    `cancel_requested`, `aborted`, ...) are the async context's own, read
    directly — they are plain attribute reads there too. Methods block the
    calling thread until the worker's loop has run them.

    `abort_event` is a `threading.Event` here: `ctx.abort_event.wait(timeout)`
    is a sleep that a cancel request or a lost lease cuts short.
    """

    def __init__(self, ctx: TaskContext, loop: asyncio.AbstractEventLoop):
        self._ctx = ctx
        self._loop = loop
        self._abort = threading.Event()
        # Built on the loop, by the worker, so registering the hook needs no
        # hop; the hook itself only sets a threading.Event, safe from anywhere.
        ctx._on_abort(self._abort.set)

    @property
    def abort_event(self) -> threading.Event:
        """Set at the moment `aborted` turns true: the lease was lost, or a
        cancel was requested."""
        return self._abort

    def progress(self, value: float | None, message: str | None = None) -> Task:
        return self._run(self._ctx.progress(value, message))

    def heartbeat(self) -> Task:
        return self._run(self._ctx.heartbeat())

    def canceled(self) -> bool:
        """Cooperative cancel check that asks the database now. `cancel_requested`
        is the same answer without the round trip, as of the last heartbeat."""
        return self._run(self._ctx.canceled())

    def succeed(self, result: Any = None) -> Task | None:
        return self._run(self._ctx.succeed(result))

    def fail(self, error: Any = "task failed", *, retryable: bool = True) -> Task | None:
        return self._run(self._ctx.fail(error, retryable=retryable))

    def submit(self, name: Any, payload: dict[str, Any] | None = None, **kwargs: Any) -> Task:
        return self._run(self._ctx.submit(name, payload, **kwargs))

    def __getattr__(self, name: str) -> Any:
        # Everything not spelled out above: the read-only members, and any
        # method the async context has or gains. A coroutine method comes back
        # blocking, so the two contexts cannot drift apart by one of them
        # growing a member the other was not taught.
        if name.startswith("_"):
            raise AttributeError(name)
        value = getattr(self._ctx, name)
        if inspect.iscoroutinefunction(value):
            return self._blocking(value)
        return value

    def _blocking(self, method: Callable[..., Coroutine[Any, Any, Any]]) -> Callable[..., Any]:
        @functools.wraps(method)
        def call(*args: Any, **kwargs: Any) -> Any:
            return self._run(method(*args, **kwargs))

        return call

    def _run(self, coro: Coroutine[Any, Any, Any]) -> Any:
        try:
            running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is self._loop:
            # On the worker's loop after all: a plain function that handed back a
            # coroutine, which the worker awaits on the loop with the context it
            # was called with. Blocking here would wait on the very thread that
            # has to do the work, so the coroutine goes back to be awaited —
            # which is how the async context reads, and what that code expects.
            return coro
        try:
            future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        except RuntimeError:
            # The loop has closed: the worker is gone and so is the store.
            coro.close()
            raise
        while True:
            try:
                return future.result(timeout=_LOOP_CHECK_S)
            except concurrent.futures.CancelledError:
                # The loop cancelled it on its way down. Not re-raised as it is:
                # out of a handler's thread a CancelledError reads as the worker
                # cancelling the call, which is not what happened.
                raise RuntimeError(
                    "the worker's event loop shut down while this call was running"
                ) from None
            except concurrent.futures.TimeoutError:
                if future.done():
                    # The call itself timed out; that is its answer.
                    raise
                if self._loop.is_closed():
                    # Accepted by a loop that then closed without running it.
                    # Without this the thread would wait for ever, and the
                    # interpreter with it.
                    future.cancel()
                    with contextlib.suppress(RuntimeError, ValueError):
                        coro.close()
                    raise RuntimeError(
                        "the worker's event loop closed before this call could run"
                    ) from None
