// A wait polls even where the store pushes completions, because a push is never
// required to arrive. With the push live that poll is only a guard, and it used
// to run on the same 100 -> 500ms schedule as a wait with nothing else to go on:
// 128 callers waiting on Postgres cost some 256 status reads a second while
// LISTEN was doing the actual work. The ceiling now relaxes to 5s for as long as
// the push covers the wait, and only then.
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  CairnQ,
  type PgExecutor,
  type PgSession,
  PostgresStore,
  type Row,
  type WaitOptions,
} from "../src/index.js";
import type { DoneWatch } from "../src/store/base.js";
import { MAX_POLL_MS, PUSHED_MAX_POLL_MS } from "../src/wait.js";
import { freshDbPath, succeedNext, waitFor } from "./helpers.js";

// The naps a wait asks for when it starts at 100ms and grows 1.5x a beat.
const UNPUSHED = [100, 150, 225, 337, 500, 500, 500, 500, 500, 500, 500, 500];
const PUSHED = [100, 150, 225, 337, 505, 757, 1135, 1702, 2553, 3829, 5000, 5000];

describe("wait poll ceiling while the completion is pushed", () => {
  let client: CairnQ;

  beforeEach(async () => {
    client = CairnQ.sqlite(freshDbPath());
    await client.connect();
  });

  afterEach(async () => {
    await client.close();
  });

  /**
   * Run a wait against a watch that naps for no time at all and records how
   * long each nap was asked to be; the one queued task is finished after
   * `beats` of them. The asks are the schedule, so nothing here waits on a
   * clock.
   */
  async function napsOf(
    wait: () => Promise<unknown>,
    live: (beat: number) => boolean,
    beats = PUSHED.length,
  ): Promise<number[]> {
    const store = client.store;
    const naps: number[] = [];
    const watch: DoneWatch = {
      async wait(ms) {
        naps.push(ms);
        if (naps.length === beats) await succeedNext(client);
        // A nap that takes no time never yields to a test timeout.
        if (naps.length > beats + 3) throw new Error("the wait outlived its task");
      },
      close() {},
      get live() {
        return live(naps.length);
      },
    };
    const realWatch = store.taskDoneWatch.bind(store);
    store.taskDoneWatch = () => watch;
    try {
      await wait();
    } finally {
      store.taskDoneWatch = realWatch;
    }
    return naps;
  }

  const LONG = { timeoutMs: 3_600_000 };
  const waitById = (opts: WaitOptions = LONG) => async () =>
    client.wait((await client.submit("job", {})).id, opts);

  it("backs off to 5s instead of 500ms while the push is live", async () => {
    expect(PUSHED_MAX_POLL_MS).toBe(5_000);
    const naps = await napsOf(waitById(), () => true);
    expect(naps).toEqual(PUSHED);
  });

  it("keeps the 500ms ceiling when nothing is pushing", async () => {
    expect(MAX_POLL_MS).toBe(500);
    const naps = await napsOf(waitById(), () => false);
    expect(naps).toEqual(UNPUSHED);
  });

  it("uses a ceiling the caller names as is, pushed or not", async () => {
    // Including one that names the unpushed default: asking for 500 means 500.
    for (const maxPollMs of [300, 500, 20_000]) {
      for (const live of [true, false]) {
        const naps = await napsOf(waitById({ ...LONG, maxPollMs }), () => live, 16);
        expect(Math.max(...naps)).toBe(maxPollMs);
      }
    }
  });

  it("relaxes the wait inside call too", async () => {
    const naps = await napsOf(() => client.call("job", {}, LONG), () => true);
    expect(naps).toEqual(PUSHED);
  });

  it("returns to the unpushed schedule while the push is down, and back after", async () => {
    // Live, then lost for three beats, then live again. The naps taken without
    // the push are the ones a wait that never had it would take at that point.
    const naps = await napsOf(waitById(), (beat) => beat < 11 || beat >= 14, 16);
    expect(naps.slice(0, 11)).toEqual(PUSHED.slice(0, 11));
    expect(naps.slice(11, 14)).toEqual([500, 500, 500]);
    expect(naps.slice(14)).toEqual([5_000, 5_000]);
  });

  it("takes no pushed nap after a read the push was not there for", async () => {
    // The listener comes up while the status is being read: a completion that
    // landed between the start of that read and the listener was pushed to
    // nobody, so the nap that follows must be the short one. Here that is every
    // beat — up at the end of each read, down again by the next.
    const store = client.store;
    const realProbe = store.getStatus.bind(store);
    let reads = 0;
    store.getStatus = async (id: string) => {
      const ref = await realProbe(id);
      reads += 1;
      return ref;
    };
    try {
      // Down before the read of each beat, up from the end of it until the nap.
      const naps = await napsOf(waitById(), (beat) => reads > beat);
      expect(naps).toEqual(UNPUSHED);
    } finally {
      store.getStatus = realProbe;
    }
  });

  it("never relaxes a wait that follows a key", async () => {
    // A push announces a task finishing, not a key being repointed: after a
    // `replace` of a running task only the poll finds the new task.
    const naps = await napsOf(
      async () => {
        await client.submit("job", {}, { key: "k" });
        return client.waitByKey("k", LONG);
      },
      () => true,
    );
    // The first wake after the key resolves opens the watch and does not nap.
    expect(naps).toEqual(UNPUSHED.slice(1).concat(500));
  });

  it("reports no push from a store that has none", async () => {
    const watch = client.store.taskDoneWatch("t1");
    expect(watch.live).toBe(false);
    watch.close();
  });
});

describe("a Postgres watch says whether the push is live", () => {
  /** An executor that connects, and listens the way `listen` says (or not at all). */
  function executor(listen?: PgExecutor["listen"]): PgExecutor {
    const session: PgSession = {
      async query(text: string): Promise<Row[]> {
        return /protocol_version/.test(text) && /select/i.test(text) ? [{ value: "1" }] : [];
      },
      async exec(): Promise<void> {},
    };
    return {
      query: session.query,
      exec: session.exec,
      tx: (fn) => fn(session),
      listen,
      async close(): Promise<void> {},
    };
  }

  it("is live once LISTEN is up, and not before", async () => {
    let open: (() => void) | null = null;
    const store = new PostgresStore(
      executor(async () => {
        await new Promise<void>((resolve) => (open = resolve));
        return () => {};
      }),
    );
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await waitFor(() => open !== null);
    expect(watch.live).toBe(false); // still connecting
    open!();
    await waitFor(() => watch.live);
    watch.close();
    await store.close();
  });

  it("is never live on an executor that cannot listen", async () => {
    const store = new PostgresStore(executor());
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await new Promise((r) => setTimeout(r, 20));
    expect(watch.live).toBe(false);
    watch.close();
    await store.close();
  });

  it("stops being live when the listener drops, and re-reads once it is back", async () => {
    let drop: (() => void) | null = null;
    let listens = 0;
    const store = new PostgresStore(
      executor(async (_channels, _onNotify, onClose) => {
        listens++;
        drop = onClose;
        return () => {};
      }),
    );
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await waitFor(() => watch.live);

    drop!();
    expect(watch.live).toBe(false); // and asking starts the reconnect
    await waitFor(() => watch.live);
    expect(listens).toBe(2);

    // Whatever finished while nothing was listening notified nobody. The first
    // wait after the gap must not sleep on the reconnected listener's word.
    const started = Date.now();
    await watch.wait(5_000);
    expect(Date.now() - started).toBeLessThan(1_000);
    watch.close();
    await store.close();
  });
});
