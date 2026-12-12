/**
 * `list` is newest first by id, and pages by cursor.
 *
 * It used to order by `created_at_ms`, which nothing indexes, and page by
 * `offset` — so every call sorted the table to return a hundred rows, a deep
 * page read and discarded everything before it, and a task submitted between
 * two pages shifted the next one by a row. An id is a ULID, time-ordered and
 * already indexed as the primary key; `beforeId` continues from the last task
 * of the previous page.
 *
 * The statement's plan is pinned in cairnq-py/tests/test_query_plans.py, and
 * the cursor's semantics for both SDKs in the list_keyset scenario. What is here
 * is paging through a real store on each backend — including that the
 * database's own ordering of ids is the one the ids were minted in, which on
 * Postgres depends on a collation no scenario with three tasks would exercise.
 *
 * The Python twin (tests/test_list_keyset.py) asserts the same behaviors.
 */

import { beforeEach, expect, it } from "vitest";

import { type CairnQ } from "../src/index.js";
import { specialize } from "../src/store/base.js";
import { describeBackends } from "./backends.js";
import { sleep } from "./helpers.js";

let client: CairnQ;

it("rewrites a supplied cursor to a plain range, and leaves an absent one alone", () => {
  // The optional form cannot seek: planned before the cursor has a value, it
  // is a per-row check on a scan from the top. Supplied, it must become the
  // range the scan starts from.
  const sql =
    "select * from t where (:name is null or name = :name)" +
    " and (:before_id::text is null or id < :before_id) order by id desc";
  expect(specialize(sql, { name: null, before_id: null })).toBe(sql);
  expect(specialize(sql, { name: null, before_id: "x" })).toBe(
    "select * from t where (:name is null or name = :name) and id < :before_id order by id desc",
  );
  expect(specialize(sql, { name: "n", before_id: "x" })).toBe(
    "select * from t where name = :name and id < :before_id order by id desc",
  );
});

/** Submit `count` tasks and return their ids, newest first. */
async function submitMany(count: number, name: (i: number) => string = () => "job") {
  const ids: string[] = [];
  for (let i = 0; i < count; i++) ids.push((await client.submit(name(i), { i })).id);
  // Byte order is the order ULIDs are minted to sort in; several of these share
  // a millisecond, so this is not simply submission order reversed.
  return ids.sort().reverse();
}

/** Every page of a listing, following the cursor until a page comes back empty. */
async function pages(input: Parameters<CairnQ["list"]>[0] = {}, limit = 10) {
  const out: string[][] = [];
  let beforeId: string | undefined;
  for (let guard = 0; guard < 100; guard++) {
    const page = await client.list({ ...input, limit, beforeId });
    if (!page.length) return out;
    out.push(page.map((t) => t.id));
    beforeId = page.at(-1)!.id;
  }
  throw new Error("paging never reached an empty page");
}

describeBackends("list by cursor", (backend) => {
  beforeEach(async () => {
    client = await backend.client();
  });

  it("lists newest first", async () => {
    const order: string[] = [];
    for (let i = 0; i < 4; i++) {
      order.push((await client.submit("job", { i })).id);
      await sleep(5); // a millisecond of their own each, so the order is theirs
    }
    expect((await client.list()).map((t) => t.id)).toEqual(order.reverse());
  });

  it("orders tasks that share a millisecond by id, as the ids themselves sort", async () => {
    const ids = await submitMany(40);
    expect((await client.list()).map((t) => t.id)).toEqual(ids);
  });

  it("pages through every task exactly once with beforeId", async () => {
    const ids = await submitMany(25);
    const got = await pages({}, 10);
    expect(got.map((p) => p.length)).toEqual([10, 10, 5]);
    expect(got.flat()).toEqual(ids);
  });

  it("is not shifted by tasks submitted between two pages", async () => {
    const ids = await submitMany(6);
    const first = await client.list({ limit: 3 });
    expect(first.map((t) => t.id)).toEqual(ids.slice(0, 3));

    // offset: 3 would now return rows the first page already showed.
    await sleep(5);
    await submitMany(3);
    const second = await client.list({ limit: 3, beforeId: first.at(-1)!.id });
    expect(second.map((t) => t.id)).toEqual(ids.slice(3));
  });

  it("applies the cursor together with a filter", async () => {
    const ids = await submitMany(20, (i) => (i % 2 ? "odd" : "even"));
    const odd = new Set((await client.list({ name: "odd" })).map((t) => t.id));
    expect(odd.size).toBe(10);

    const got = await pages({ name: "odd" }, 4);
    expect(got.map((p) => p.length)).toEqual([4, 4, 2]);
    expect(got.flat()).toEqual(ids.filter((id) => odd.has(id)));
  });

  it("takes a cursor whose task is gone: it is a position, not a row", async () => {
    const ids = await submitMany(5);
    await client.cancel(ids[1]);
    await sleep(5); // purge takes what completed BEFORE now, to the millisecond
    expect(await client.purge({ olderThanMs: 0 })).toEqual([ids[1]]);

    const rest = await client.list({ beforeId: ids[1] });
    expect(rest.map((t) => t.id)).toEqual(ids.slice(2));
  });

  it("returns nothing before the oldest task", async () => {
    const ids = await submitMany(3);
    expect(await client.list({ beforeId: ids.at(-1) })).toEqual([]);
  });

  it("still honours offset, alone and after a cursor", async () => {
    const ids = await submitMany(8);
    expect((await client.list({ limit: 3, offset: 2 })).map((t) => t.id)).toEqual(ids.slice(2, 5));
    expect(
      (await client.list({ limit: 2, offset: 1, beforeId: ids[2] })).map((t) => t.id),
    ).toEqual(ids.slice(4, 6));
  });
});
