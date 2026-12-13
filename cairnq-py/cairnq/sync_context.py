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

_LOOP_SHUT_DOWN = "the worker's event loop shut down while this call was running"


class SyncTaskContext:
    """`TaskContext` for a handler that is a plain function.

    Read-only members (`payload`, `attempt`, `task_id`, `lost_lease`,
    `cancel_requested`, `aborted`, ...) are the async context's own, read
    directly — they are plain attribute reads there too. Methods block the
    calling thread until the worker's loop has run them.

    `abort_event` is a `threading.Event` here: `ctx.abort_event.wait(timeout)`
    is a sleep that a cancel request or a lost lease cuts short. `lease_lost`
    is still the async context's `asyncio.Event`, which a thread can read
    (`lost_lease`) but not wait on.

    One kind of handler holds this context on the worker's loop rather than
    on a thread: a plain function that returns a coroutine, which the worker
    awaits. There every member reads as the async context's does — a method
    returns its coroutine, and `abort_event` is the `asyncio.Event` — since
    anything that blocked would block the loop that has to do the work.

    A handler may also run a loop of its own on its thread (`asyncio.run`
    inside the plain function). Code on that loop awaits the methods too:
    each returns an awaitable that completes when the worker's loop has run
    the call — so `if ctx.canceled():` without `await` is always true on
    that loop. `abort_event` stays the `threading.Event` there — the worker's
    `asyncio.Event` belongs to another loop — so wait on it off the loop:
    `await asyncio.to_thread(ctx.abort_event.wait, timeout)`.
    """

    def __init__(self, ctx: TaskContext, loop: asyncio.AbstractEventLoop):
        self._ctx = ctx
        self._loop = loop
        self._abort = threading.Event()
        # Built on the loop, by the worker, so registering the hook needs no
        # hop; the hook itself only sets a threading.Event, safe from anywhere.
        ctx._on_abort(self._abort.set)

    @property
    def abort_event(self) -> threading.Event | asyncio.Event:
        """Set at the moment `aborted` turns true: the lease was lost, or a
        cancel was requested. A `threading.Event` on the handler's thread;
        on the worker's loop, the async context's `asyncio.Event` — waiting
        on a threading one there would stop the loop that sets it."""
        if self._on_loop():
            return self._ctx.abort_event
        return self._abort

    def _on_loop(self) -> bool:
        try:
            return asyncio.get_running_loop() is self._loop
        except RuntimeError:
            return False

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
            here: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            here = None
        if here is self._loop:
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
        if here is not None:
            # On a loop of the handler's own (`asyncio.run` inside a plain
            # function): the caller is a coroutine and awaits what it is given,
            # as it did when a sync handler held the async context. The call
            # still runs on the worker's loop, which owns the store; this is
            # its outcome, awaitable from the loop that asked.
            return here.create_task(self._outcome_elsewhere(future, coro))
        while True:
            try:
                return future.result(timeout=_LOOP_CHECK_S)
            except concurrent.futures.CancelledError:
                # The loop cancelled it on its way down. Not re-raised as it is:
                # out of a handler's thread a CancelledError reads as the worker
                # cancelling the call, which is not what happened.
                raise RuntimeError(_LOOP_SHUT_DOWN) from None
            except concurrent.futures.TimeoutError:
                if future.done():
                    # The call ended in the instant after this wait gave up,
                    # or the timeout is the call's own. Its outcome says
                    # which: the result, what it raised, or the same
                    # shutdown as above read one line late.
                    try:
                        return future.result()
                    except concurrent.futures.CancelledError:
                        raise RuntimeError(_LOOP_SHUT_DOWN) from None
                self._give_up_if_closed(future, coro)

    def _give_up_if_closed(
        self, future: concurrent.futures.Future[Any], coro: Coroutine[Any, Any, Any]
    ) -> None:
        """Raise if the worker's loop accepted the call and then closed without
        finishing it. Without this whoever waits would wait for ever — a
        thread, and the interpreter with it.

        A call that finished before the loop closed is left alone: it ran, a
        write it made is in the store, and its outcome is the caller's to read
        on its next look. A closed loop runs nothing more, so what is not done
        by now never will be."""
        if not self._loop.is_closed():
            return
        if future.done():
            return
        # Not cancelled: cancelling would try to reach the task through the
        # closed loop, which only logs an error. Nothing is left to run it.
        with contextlib.suppress(RuntimeError, ValueError):
            coro.close()
        raise RuntimeError("the worker's event loop closed before this call finished") from None

    async def _outcome_elsewhere(
        self, future: concurrent.futures.Future[Any], coro: Coroutine[Any, Any, Any]
    ) -> Any:
        """The outcome of a call running on the worker's loop, awaited from a
        loop of the handler's own — with the blocking path's reading of a
        worker's loop that shuts down or closes meanwhile."""
        waiting = asyncio.wrap_future(future)
        try:
            while not waiting.done():
                await asyncio.wait({waiting}, timeout=_LOOP_CHECK_S)
                if not waiting.done():
                    self._give_up_if_closed(future, coro)
        except asyncio.CancelledError:
            # This side stopped waiting: the call is not wanted any more.
            waiting.cancel()
            raise
        if waiting.cancelled():
            # Cancelled from the worker's side. Passed on as it is, it would
            # read to the handler's coroutine as its own task being cancelled.
            raise RuntimeError(_LOOP_SHUT_DOWN)
        return waiting.result()
