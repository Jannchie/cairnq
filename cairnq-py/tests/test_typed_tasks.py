"""The runtime half of the typed task surface.

`ErrorEnvelope` and the overloads on `call` make claims a type checker takes on
trust: that a failed task's `error` has five known fields, that an error can
outlive the attempt that wrote it, that `call(task_def, ...)` hands back the
definition's result. This checks the first two against what the store actually
returns, on both dialects, and that the declarations a checker reads say the
third.

The Node twin (test/typed-tasks.test.ts) asserts the same behaviors.
"""

from __future__ import annotations

import asyncio
import sys
import typing
from typing import Any

import pytest

from cairnq import (
    AlreadyExists,
    CairnQ,
    ErrorEnvelope,
    Task,
    TaskContext,
    TaskDef,
    TaskError,
    TaskFailed,
)
from cairnq.errors import error_envelope

ENVELOPE_FIELDS = {"type", "code", "message", "retryable", "details"}


async def test_typed_reuse_requires_the_same_name(backend: Any) -> None:
    client = await backend.client()
    double = TaskDef[dict[str, int], int]("double")
    first = await client.submit("other", {}, key="shared")
    mismatch = "task with key 'shared' has name 'other', expected 'double'"
    with pytest.raises(AlreadyExists, match=mismatch):
        await client.submit(double, {"n": 1}, key="shared")
    with pytest.raises(AlreadyExists):
        await client.call(double, {"n": 1}, key="shared", timeout_ms=0)
    assert (await client.submit("double", {}, key="shared")).id == first.id
    worker = backend.worker(poll_interval_ms=20)

    @worker.task("parent")
    async def parent(ctx: TaskContext) -> bool:
        with pytest.raises(AlreadyExists):
            await ctx.submit(double, {"n": 2}, key="shared")
        return True

    async with worker.background():
        assert await client.call("parent", {}, timeout_ms=5000, poll_ms=10)
    new = await client.submit(double, {"n": 3}, key="shared", conflict="replace")
    assert (await client.submit(double, {"n": 4}, key="shared")).id == new.id


async def test_wait_takes_the_task_submit_returned_from_the_client_and_from_a_handler(backend):
    client = await backend.client()
    double: TaskDef[dict, dict] = TaskDef("double")
    parent: TaskDef[dict, dict] = TaskDef("parent")
    worker = backend.worker(poll_interval_ms=20, concurrency=2)

    @worker.task(double)
    async def run_double(ctx, payload):
        return {"doubled": payload["n"] * 2}

    @worker.task(parent)
    async def run_parent(ctx, payload):
        child = await ctx.submit(double, {"n": payload["n"]})
        done = await ctx.wait(child, timeout_ms=5_000, poll_ms=20)
        return {"child": done.result["doubled"] if done.succeeded else -1}

    async with worker.background():
        task = await client.submit(parent, {"n": 21})
        done = await client.wait(task, timeout_ms=8_000, poll_ms=20)

    assert isinstance(done, Task)
    assert done.status == "succeeded"
    assert done.result == {"child": 42}


async def test_a_failed_task_has_an_error_envelope_of_exactly_the_declared_fields_and_no_result(
    backend,
):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20)

    @worker.task("thrown")
    async def thrown(ctx):
        raise RuntimeError("boom")

    @worker.task("refused")
    async def refused(ctx):
        raise TaskError("no such record", code="not_found", retryable=False)

    @worker.task("settled")
    async def settled(ctx):
        await ctx.fail("bad input", retryable=False)

    @worker.task("partial")
    async def partial(ctx):
        # An envelope with fields left out is still recorded whole.
        await ctx.fail({"code": "no_source"}, retryable=False)

    async with worker.background():
        submitted = [
            await client.submit("thrown", {}, max_attempts=1),
            await client.submit("refused", {}),
            await client.submit("settled", {}),
            await client.submit("partial", {}),
        ]
        tasks = await asyncio.gather(
            *(client.wait(t, timeout_ms=5_000, poll_ms=20) for t in submitted)
        )

    for task in tasks:
        assert task.status == "failed"
        assert task.result is None
        assert set(task.error) == ENVELOPE_FIELDS
        assert isinstance(task.error["type"], str)
        assert isinstance(task.error["code"], str)
        assert isinstance(task.error["message"], str)
        assert isinstance(task.error["retryable"], bool)
        assert isinstance(task.error["details"], dict)
        # What a caller does with it next has to type-check and work.
        assert TaskFailed(task.error, task.id).code == task.error["code"]
    assert tasks[1].error["code"] == "not_found"


async def test_a_task_that_succeeded_on_its_second_attempt_keeps_the_first_one_s_error(backend):
    client = await backend.client()
    worker = backend.worker(poll_interval_ms=20, retry_backoff_ms=10)

    @worker.task("flaky")
    async def flaky(ctx):
        if ctx.attempt == 1:
            raise RuntimeError("first try")
        return {"attempt": ctx.attempt}

    async with worker.background():
        task = await client.submit("flaky", {})
        done = await client.wait(task, timeout_ms=5_000, poll_ms=20)

    # Why `error` is annotated `ErrorEnvelope | None` on every task, succeeded
    # ones included.
    assert done.status == "succeeded"
    assert done.result == {"attempt": 2}
    assert done.error["message"] == "first try"
    assert set(done.error) == ENVELOPE_FIELDS


def test_the_declared_envelope_is_the_one_the_sdk_builds():
    built = error_envelope(type="T", code="c", message="m", retryable=False)
    assert set(built) == ENVELOPE_FIELDS
    assert set(ErrorEnvelope.__annotations__) == ENVELOPE_FIELDS
    assert ErrorEnvelope.__required_keys__ == frozenset(ENVELOPE_FIELDS)


@pytest.mark.skipif(sys.version_info < (3, 11), reason="typing.get_overloads is 3.11+")
def test_call_is_declared_to_return_the_result_type_of_the_definition_it_is_given():
    overloads = typing.get_overloads(CairnQ.call)
    assert len(overloads) == 2
    typed, named = (typing.get_type_hints(fn) for fn in overloads)

    # call(TaskDef[P, R], P | None, ...) -> R
    assert typing.get_origin(typed["name"]) is TaskDef
    payload_type, result_type = typing.get_args(typed["name"])
    assert isinstance(result_type, typing.TypeVar)
    assert typed["return"] is result_type
    assert payload_type in typing.get_args(typed["payload"])

    # call(str, ...) -> Any: a name carries no types.
    assert named["name"] is str
    assert named["return"] is Any

    # The overloads are all a checker reads. A keyword one of them declares
    # takes what the implementation takes, or a valid call is rejected:
    # max_poll_ms=None was, once the implementation had learned to accept it.
    actual = typing.get_type_hints(CairnQ.call)
    for declared in (typed, named):
        for keyword in ("timeout_ms", "poll_ms", "max_poll_ms"):
            assert declared[keyword] == actual[keyword], keyword
