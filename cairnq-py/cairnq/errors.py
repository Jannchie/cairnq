"""Error types. The wire protocol only carries JSON error envelopes
(`{type, code, message, retryable, details}`); these Python exceptions wrap them
at the SDK boundary."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ._ids import now_ms
from .models import Task


def error_envelope(
    *,
    type: str,
    code: str,
    message: str,
    retryable: bool,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The single shape of the JSON error envelope (see PROTOCOL.md). Everything
    that records an error — a handler exception, a missing handler, lease expiry,
    a raised TaskError — builds it here, so the contract's fields live in one place."""
    return {
        "type": type,
        "code": code,
        "message": message,
        "retryable": retryable,
        "details": details or {},
    }


def exception_envelope(exc: BaseException, *, retryable: bool = True) -> dict[str, Any]:
    """How an arbitrary exception becomes an envelope. Split out from
    `as_envelope` below so the exception arm is nameable on its own; everything
    that records a raised handler error reaches it through that one classifier,
    which is what keeps `code` and the `type`-from-class-name rule from drifting
    between the ways a failure can be recorded."""
    return error_envelope(
        type=type(exc).__name__, code="handler_error", message=str(exc), retryable=retryable
    )


class CairnQError(Exception):
    """Base for all CairnQ SDK errors."""


class AlreadyExists(CairnQError):
    """The key exists and reuse was rejected or would violate a task definition."""

    def __init__(
        self, key: str, *, actual: str | None = None, expected: str | None = None
    ) -> None:
        self.key = key
        message = f"task with key {key!r} already exists"
        if actual is not None and expected is not None:
            message = f"task with key {key!r} has name {actual!r}, expected {expected!r}"
        super().__init__(message)


class QueueFull(CairnQError):
    """A gated submit waited out `max_queue_wait_ms` without the queue draining
    below its depth limit. Nothing was enqueued.

    Distinct from a slow submit on purpose: a queue this far behind is a capacity
    problem, and a caller that silently retries forever converts it into an
    invisible one."""

    def __init__(self, queue: str, max_depth: int, waited_ms: int):
        self.queue = queue
        self.max_depth = max_depth
        self.waited_ms = waited_ms
        super().__init__(
            f"queue {queue!r} still holds {max_depth} or more queued tasks after "
            f"{waited_ms}ms; refusing to enqueue more"
        )


def _timeout_detail(task: Task | None, key: str | None, served_by: int | None) -> str:
    """One line of "why hasn't this finished" from the last snapshot wait()
    observed. No worker running, no handler for the name, wrong queue, and two
    processes on different database files all look identical from the API side —
    queued, never claimed — so that case names the likely causes.

    `served_by` is how many live workers report a handler for the task's name on
    its queue, when wait looked (see TaskTimeout.served_by). With it the queued
    case stops guessing: nobody is there to run the task, or somebody is and has
    not got to it."""
    if task is None:
        if key is not None:
            return "no task under this key — never submitted, or already purged?"
        return "task not found — wrong database file, or already purged?"
    if task.queued:
        delay_ms = task.run_at_ms - now_ms()
        handler = f"a handler for '{task.name}' on queue '{task.queue}'"
        if task.attempt == 0 and delay_ms <= 0:
            if served_by is None:
                return (
                    f"never claimed by a worker — is a worker running with {handler}, "
                    "against this same database?"
                )
            if served_by == 0:
                return (
                    f"never claimed by a worker — no running worker reports {handler}; "
                    "is one started, against this same database?"
                )
            return (
                f"never claimed by a worker — {served_by} running worker(s) report "
                f"{handler}, so they are busy or the task is behind a backlog"
            )
        next_run = f", next run in ~{delay_ms}ms" if delay_ms > 0 else ""
        if served_by is None or delay_ms > 0:
            served = ""
        elif served_by == 0:
            served = f"; no running worker reports {handler}"
        else:
            served = f"; {served_by} running worker(s) report {handler}"
        return f"still queued (attempt {task.attempt}/{task.max_attempts}){next_run}{served}"
    if task.cancel_requested:
        return "cancel requested, waiting for the handler to observe it"
    return f"still running (attempt {task.attempt}/{task.max_attempts})"


class TaskTimeout(CairnQError):
    """wait/call did not reach a terminal status within the timeout. The task
    keeps running, so `task_id` is the handle for picking the wait back up —
    `wait(err.task_id)` re-attaches to the same task from anywhere that can reach
    the store. `task` is the last snapshot wait() observed (None if the lookup
    found nothing), and the message says what state it was stuck in — a
    queued-never-claimed task is the classic first-run failure (no worker, no
    handler, wrong queue or file).

    `key` is set when the wait watched a key rather than an id; `task_id` is then
    the task the key pointed at, or the key itself when it pointed at nothing —
    there was no id to report.

    `served_by` is how many running workers report a handler for the task's name
    on its queue, for a task that timed out still `queued` — 0 says nobody is
    there to run it, anything else that those workers are busy or the task is
    behind a backlog. None when there was nothing to look up (the task was not
    queued) or the lookup itself failed. It counts what workers report, so one
    on an SDK from before workers reported, or with `presence_interval_ms=0`,
    is not in it."""

    def __init__(
        self,
        task_id: str,
        *,
        timeout_ms: int | None = None,
        task: Task | None = None,
        key: str | None = None,
    ):
        self.task_id = task_id
        self.task = task
        self.key = key
        self.served_by: int | None = None
        self._timeout_ms = timeout_ms
        super().__init__(self._message())

    def _message(self) -> str:
        subject = f"task {self.task_id}" if self.key is None else f"key {self.key}"
        if self._timeout_ms is None:
            return f"{subject} did not finish in time"
        detail = _timeout_detail(self.task, self.key, self.served_by)
        return f"{subject} did not finish within {self._timeout_ms}ms: {detail}"

    def explain(self, served_by: int) -> None:
        """Record who was there to run the task, and say so in the message.
        Called by wait once it has looked; not part of constructing the error
        because the look is a read, and the error is built where none can be
        awaited."""
        self.served_by = served_by
        self.args = (self._message(),)


class TaskFailed(CairnQError):
    """A waited-on task ended in `failed`. The envelope's fields are unpacked onto
    the exception — read `e.code` / `e.message` / `e.retryable` / `e.details` instead
    of indexing `e.error` (the raw envelope stays available on `e.error`).

    `task_id` names the task that failed, as it does on TaskCanceled and
    TaskTimeout — the handle for `get` or `retry`. It is None only on an error
    built from a bare envelope, with no task to name."""

    def __init__(self, error: Mapping[str, Any] | None, task_id: str | None = None):
        self.task_id = task_id
        self.error: Mapping[str, Any] = error or {}
        self.type = self.error.get("type", "TaskError")
        self.code = self.error.get("code", "task_error")
        self.message = self.error.get("message", "task failed")
        self.retryable = bool(self.error.get("retryable", False))
        self.details = self.error.get("details") or {}
        super().__init__(self.message)


class TaskCanceled(CairnQError):
    """A waited-on task ended in `canceled`."""

    def __init__(self, task_id: str):
        self.task_id = task_id
        super().__init__(f"task {task_id} was canceled")


class LostLease(CairnQError):
    """A worker write affected 0 rows: the attempt that made it no longer holds
    the task — its lease expired and the task was recovered, and possibly claimed
    again. The worker must stop touching this task."""

    def __init__(self, task_id: str):
        self.task_id = task_id
        super().__init__(f"lost lease on task {task_id}")


class AlreadySettled(CairnQError):
    """A write through a TaskContext whose task this handler has already settled
    — `progress()` or `heartbeat()` after `succeed()` / `fail()`.

    Not a LostLease, which it used to be reported as: nobody took the task, the
    handler finished it. The difference matters to a batch, where a lost lease
    concerns one task and says nothing about its neighbours. Settling twice is
    still a no-op and raises nothing."""

    def __init__(self, task_id: str):
        self.task_id = task_id
        super().__init__(
            f"task {task_id} is already settled; nothing more can be written to it"
        )


class ProtocolVersionMismatch(CairnQError):
    """The storage protocol major version is incompatible with this SDK."""


class UnsupportedBackend(CairnQError):
    """This store cannot do what was asked, and no argument would change that —
    the capability belongs to the backend, not to the call.

    Raised by `complete_in` on a store with no driver session to share (SQLite
    has none). A CairnQError rather than NotImplementedError so the same `except`
    works across both SDKs; the TypeScript SDK raises the same named error.
    """


class SchemaMismatch(CairnQError):
    """This connection is not pointed at the cairnq installation the rest of
    the deployment is using — raised at connect, before any task is written.

    The schema a Postgres connection resolves to is out-of-band configuration
    (``search_path``, a ``schema`` argument, a pool's server_settings), so two
    processes given the same DSN can still land in different schemas. Every
    migration is ``create table if not exists``, so the odd one out does not
    fail: it builds a second, empty installation and its protocol version check
    passes against the ``cairnq_meta`` it just created. Left undetected, an API
    and a worker then agree about everything except WHERE, and no task ever
    crosses.

    The TypeScript SDK raises the same named error.
    """


class StoreClosed(CairnQError):
    """The store was closing when this operation asked for it.

    ``close()`` waits for the work already accepted — a group commit still
    holding writes whose callers are awaiting them, a transaction with a BEGIN
    IMMEDIATE open — and turns away everything that arrives after, so that wait
    cannot be extended indefinitely by a producer that keeps submitting. An
    operation landing in that window gets this rather than a driver error about
    a connection that vanished underneath it.

    It does not mean the store is finished for good: connecting is lazy, so a
    store used again after ``close()`` has returned simply reopens. The one
    exception is an in-memory database, whose contents live in the connection —
    reopening one would silently start from empty, so it raises this instead.
    The TypeScript SDK raises the same named error.
    """


class SerializationError(CairnQError):
    """A value could not be encoded for a protocol JSON column (non-finite
    number, set, datetime, bytes, …). Raised at the boundary — submit raises it,
    and a worker records a handler result that triggers it as a permanent
    `unserializable_result` failure. The TypeScript SDK raises the same named
    error, and rejects the same classes of value (it needs an explicit
    deny-list for the opaque built-ins this encoder already refuses; see
    dump_json)."""


class TaskError(CairnQError):
    """Raise inside a task handler to control how the failure is recorded.

    By default (`retryable=False`) the task fails permanently instead of burning
    retries on a deterministic error. Set `retryable=True` for transient errors
    you do want re-attempted. Any *other* exception a handler raises is treated as
    retryable."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "task_error",
        retryable: bool = False,
        type: str | None = None,
        details: dict[str, Any] | None = None,
    ):
        self.code = code
        self.retryable = retryable
        self.type = type or "TaskError"
        self.details = details or {}
        super().__init__(message)

    def envelope(self) -> dict[str, Any]:
        return error_envelope(
            type=self.type,
            code=self.code,
            message=str(self),
            retryable=self.retryable,
            details=self.details,
        )


def as_envelope(error: Any, retryable: bool) -> tuple[dict[str, Any], bool]:
    """Normalize anything that can end a task into (envelope, retryable).

    Shared by both ways a failure is recorded — a handler passing a reason to
    `ctx.fail`, and the worker classifying an exception that ended an attempt —
    so the two cannot disagree about what a given error means. It lives here,
    beside the envelope constructors it dispatches to, rather than in the module
    that happens to expose it to handlers.

    A handler failing one task of a batch has a reason, not an exception object:
    `item.fail("no source records", retryable=False)` is the shape the real code
    wants. A TaskError carries its own retryability and wins over the argument;
    everything else takes the caller's. A ready envelope passes through, which is
    how the worker hands in the ones it composes itself — with any field it left
    out filled in as a bare reason's would be, so what is recorded is always a
    whole envelope: `ctx.fail({"code": "no_source"})` must not leave a failed
    task whose `error["message"]` is missing.
    """
    if isinstance(error, TaskError):
        return error.envelope(), error.retryable
    if isinstance(error, BaseException):
        return exception_envelope(error, retryable=retryable), retryable
    if isinstance(error, dict):
        given = {k: v for k, v in error.items() if v is not None}
        whole = TaskError("task failed", retryable=retryable).envelope()
        return {**whole, **given}, retryable
    # A bare reason is a TaskError in everything but the raising, so let
    # TaskError own its own `type`/`code` defaults rather than restating them.
    return TaskError(str(error), retryable=retryable).envelope(), retryable
