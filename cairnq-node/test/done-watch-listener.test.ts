// A watch opened while the LISTEN subscription is still coming up. Whatever
// finishes in that time notifies nobody, so once the listener is there the
// watch's first wait must not sleep on its word: it returns at once and the
// status is read again. Needs no Postgres — the listener policy runs off the
// executor the store is given.

import { expect, it } from "vitest";

import { type PgExecutor, type PgSession, PostgresStore, type Row } from "../src/index.js";
import { sleep, waitFor } from "./helpers.js";

it("does not sleep on a listener that came up after the watch was opened", async () => {
  let open!: () => void;
  const gate = new Promise<void>((resolve) => (open = resolve));
  let subscribed = false;
  const session: PgSession = {
    async query(text: string): Promise<Row[]> {
      return /protocol_version/.test(text) && /select/i.test(text) ? [{ value: "1" }] : [];
    },
    async exec(): Promise<void> {},
  };
  const executor: PgExecutor = {
    query: session.query,
    exec: session.exec,
    tx: (fn) => fn(session),
    listen: async () => {
      await gate;
      subscribed = true;
      return () => {};
    },
    async close(): Promise<void> {},
  };
  const store = new PostgresStore(executor);
  await store.connect();

  const watch = store.taskDoneWatch("t1");
  open();
  await waitFor(() => subscribed);
  await sleep(20); // the store takes the subscription

  const started = Date.now();
  await watch.wait(5_000);
  expect(Date.now() - started).toBeLessThan(1_000);

  // That was the one early return: with the listener up, the next wait sleeps.
  const again = Date.now();
  await watch.wait(150);
  expect(Date.now() - again).toBeGreaterThanOrEqual(100);

  watch.close();
  await store.close();
});
