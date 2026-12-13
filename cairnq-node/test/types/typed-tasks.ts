/**
 * Type-level tests: this file is compiled by `pnpm typecheck`, never run.
 *
 * It pins what a `TaskDef<P, R>` carries through the client — the payload and
 * result types on the task `submit` returns and `wait` resolves, and the
 * narrowing a check on `status` gives. Each `@ts-expect-error` is an assertion
 * too: the compiler rejects the directive itself once the line under it stops
 * being an error.
 */

import {
  type CairnQ,
  defineTask,
  type ErrorEnvelope,
  type Task,
  type TaskContext,
} from "../../src/index.js";

/** Compiles only when the two types are identical — `any` included. */
type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
declare function assert<T extends true>(): T;

interface In {
  text: string;
}
interface Out {
  vector: number[];
}
const embed = defineTask<In, Out>("embed");

declare const client: CairnQ;
declare const ctx: TaskContext;

export async function submitCarriesTheDefinition(): Promise<void> {
  // @ts-expect-error the default {} does not contain text
  await client.submit(embed);
  // @ts-expect-error passing undefined also selects the default {}
  await client.submit(embed, undefined, { key: "x" });
  // @ts-expect-error child tasks require the same input
  await ctx.submit(embed);
  // @ts-expect-error call must supply text too
  await client.call(embed);
  const optional = defineTask<{ text?: string }, Out>("optional");
  await client.submit(optional);
  await client.call(optional, undefined, { timeoutMs: 100 });
  await ctx.submit(optional);
  await client.submit("untyped");
  const absent = defineTask<undefined, Out>("absent");
  const empty = defineTask<null, Out>("empty");
  const maybe = defineTask<In | undefined, Out>("maybe");
  const nullable = defineTask<In | null, Out>("nullable");
  await client.submit(nullable);
  await client.call(nullable, null);
  await ctx.submit(absent);
  await client.submit(absent);
  await client.submit(empty);
  await client.submit(maybe);
  await client.submit(maybe, undefined, { key: "optional" });
  await client.submit(maybe, { text: "present" });
  await ctx.submit(maybe);
  await ctx.submit(empty);
  await client.call(absent);
  await client.call(empty);
  const result = await client.call(maybe);
  assert<Equal<typeof result, Out>>();
  // @ts-expect-error optional payloads still check explicit values
  await client.submit(maybe, { text: 1 });

  const task = await client.submit(embed, { text: "hi" });
  assert<Equal<typeof task, Task<In, Out>>>();
  assert<Equal<typeof task.payload, In>>();

  // @ts-expect-error the payload is checked against the definition
  await client.submit(embed, { text: 1 });

  const child = await ctx.submit(embed, { text: "hi" });
  assert<Equal<typeof child, Task<In, Out>>>();
}

export async function waitKeepsTheTypesOfTheTaskItIsGiven(): Promise<void> {
  const task = await client.submit(embed, { text: "hi" });
  const done = await client.wait(task);
  assert<Equal<typeof done, Task<In, Out>>>();

  if (done.status === "succeeded") {
    assert<Equal<typeof done.result, Out>>();
    assert<Equal<typeof done.error, ErrorEnvelope | null>>();
  } else if (done.status === "failed") {
    assert<Equal<typeof done.result, null>>();
    assert<Equal<typeof done.error, ErrorEnvelope>>();
    assert<Equal<typeof done.error.code, string>>();
    assert<Equal<typeof done.error.retryable, boolean>>();
  } else {
    assert<Equal<typeof done.status, "queued" | "running" | "canceled">>();
    assert<Equal<typeof done.result, null>>();
  }

  // Without the check there is no result to read off a typed task...
  // @ts-expect-error `result` is `Out | null` until the status says which
  done.result.vector;
  // ...and no envelope either.
  // @ts-expect-error `error` is `ErrorEnvelope | null` until the status says which
  done.error.code;

  const waited = await ctx.wait(task);
  assert<Equal<typeof waited, Task<In, Out>>>();
}

export async function anIdCarriesOnlyTheTypesItIsTold(): Promise<void> {
  const typed = await client.wait<In, Out>("task_1");
  assert<Equal<typeof typed, Task<In, Out>>>();
  const byKey = await client.waitByKey<In, Out>("k");
  assert<Equal<typeof byKey, Task<In, Out>>>();
  const got = await client.get<In, Out>("task_1");
  assert<Equal<typeof got, Task<In, Out> | null>>();
  const gotByKey = await client.getByKey<In, Out>("k");
  assert<Equal<typeof gotByKey, Task<In, Out> | null>>();
}

export async function anUntypedTaskReadsAsItAlwaysDid(): Promise<void> {
  // A name carries no types, and `Task` without arguments is `Task<any, any>`:
  // code written before the parameters existed keeps compiling.
  const task = await client.submit("embed", { anything: true });
  assert<Equal<typeof task, Task>>();
  assert<Equal<typeof task.payload, any>>();
  const done: Task = await client.wait(task.id);
  assert<Equal<typeof done.result, any>>();
  done.result.whatever;
  const viaGet: Task | null = await client.get(task.id);
  void viaGet;

  // `error` is the one member that got stricter: it was `any`, and is now the
  // envelope or null, so an unguarded read asks for the check.
  // @ts-expect-error `error` may be null on a task that has not failed
  done.error.message;
  if (done.status === "failed") {
    done.error.message.toUpperCase();
    // An envelope still goes wherever a plain JSON object was expected.
    const loose: Record<string, unknown> = done.error;
    void loose;
  }
}

export async function callStillResolvesTheResult(): Promise<void> {
  const out = await client.call(embed, { text: "hi" });
  assert<Equal<typeof out, Out>>();
  const untyped = await client.call("embed", {});
  assert<Equal<typeof untyped, unknown>>();
  // @ts-expect-error the string name alone cannot promise an Out
  await client.call<In, Out>("embed", { text: "hi" });
}
