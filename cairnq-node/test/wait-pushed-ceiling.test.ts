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
import { describeBackends } from "./backends.js";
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
    // null: a watch with no `live` member at all.
    live: ((beat: number) => boolean) | null,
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
    };
    if (live) Object.defineProperty(watch, "live", { get: () => live(naps.length) });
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

  it("reads a watch that does not say whether it is pushed as one that is not", async () => {
    // `live` is optional so that a store written before it existed still
    // satisfies the interface; its waits stay on the unpushed schedule.
    const naps = await napsOf(waitById(), null);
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
  /**
   * An executor that connects and, when `listens`, accepts a subscription.
   * `delivers` is whether a notification sent through it reaches the listener —
   * a pooler in transaction mode accepts the LISTEN and delivers nothing.
   */
  function pushing(
    opts: {
      listens?: boolean;
      delivers?: boolean;
      gate?: Promise<void>;
      /** Held open, the proof's query does not come back. */
      proofGate?: Promise<void>;
    } = {},
  ) {
    const { listens = true, delivers = true, gate, proofGate } = opts;
    const state = {
      listened: 0,
      drop: (): void => {},
      sent: [] as string[],
      /** The channel each proof went out on, parallel to `sent`. */
      channels: [] as string[],
      /** What the last subscription asked to hear. */
      subscribed: [] as string[],
      /** Hand the listener a notification, as the server would. */
      deliver: (channel: string, payload?: string): void => notify?.(channel, payload),
    };
    let notify: ((channel: string, payload?: string) => void) | null = null;
    const session: PgSession = {
      async query(text: string, values: unknown[] = []): Promise<Row[]> {
        if (/pg_notify/.test(text)) {
          const [channel, payload] = values as [string, string];
          state.sent.push(payload);
          state.channels.push(channel);
          await proofGate;
          if (delivers) notify?.(channel, payload);
          return [];
        }
        return /protocol_version/.test(text) && /select/i.test(text) ? [{ value: "1" }] : [];
      },
      async exec(): Promise<void> {},
    };
    const executor: PgExecutor = {
      query: session.query,
      exec: session.exec,
      tx: (fn) => fn(session),
      listen: listens
        ? async (channels, onNotify, onClose) => {
            state.listened++;
            state.subscribed = [...channels];
            await gate;
            notify = onNotify;
            state.drop = onClose;
            return () => {};
          }
        : undefined,
      async close(): Promise<void> {},
    };
    return { executor, state };
  }

  it("is live once the listener has handed back a notification sent to it, and not before", async () => {
    let open!: () => void;
    const { executor, state } = pushing({ gate: new Promise<void>((resolve) => (open = resolve)) });
    const store = new PostgresStore(executor);
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await waitFor(() => state.listened === 1);
    expect(watch.live).toBe(false); // still connecting
    open();
    await waitFor(() => watch.live === true);
    expect(watch.live).toBe(true);
    // The proof went out through the executor, not on the listener's connection.
    expect(state.sent).toHaveLength(1);
    watch.close();
    await store.close();
  });

  it("is never live behind a listener that accepts the subscription and delivers nothing", async () => {
    // LISTEN succeeding is not the push working. Trusted on that alone, every
    // wait by id behind such a pooler would be up to 5s late instead of 500ms.
    const { executor, state } = pushing({ delivers: false });
    const store = new PostgresStore(executor);
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await waitFor(() => state.sent.length === 1);
    await new Promise((r) => setTimeout(r, 20));
    expect(state.sent).toHaveLength(1);
    expect(watch.live).toBe(false);
    watch.close();
    await store.close();
  });

  it("is never live on an executor that cannot listen", async () => {
    const { executor } = pushing({ listens: false });
    const store = new PostgresStore(executor);
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await new Promise((r) => setTimeout(r, 20));
    expect(watch.live).toBe(false);
    watch.close();
    await store.close();
  });

  it("stops being live when the listener drops, and re-reads once it is back", async () => {
    const { executor, state } = pushing();
    const store = new PostgresStore(executor);
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await waitFor(() => watch.live === true);
    expect(watch.live).toBe(true);

    state.drop();
    expect(watch.live).toBe(false); // and asking starts the reconnect
    await waitFor(() => watch.live === true);
    expect(watch.live).toBe(true);
    expect(state.listened).toBe(2);
    expect(state.sent).toHaveLength(2); // a new listener proves itself again

    // Whatever finished while nothing was listening notified nobody. The first
    // wait after the gap must not sleep on the reconnected listener's word.
    const started = Date.now();
    await watch.wait(5_000);
    expect(Date.now() - started).toBeLessThan(1_000);
    watch.close();
    await store.close();
  });

  it("reconnects a dropped listener while its proof is still out", async () => {
    // The proof is a query on the pool. With every connection busy it can
    // wait a long time, and the listener that drops meanwhile must not have
    // to wait for it before it may reconnect.
    let answer!: () => void;
    const { executor, state } = pushing({
      proofGate: new Promise<void>((resolve) => (answer = resolve)),
    });
    const store = new PostgresStore(executor);
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await waitFor(() => state.sent.length === 1);
    expect(watch.live).toBe(false); // subscribed, not proven

    state.drop();
    expect(watch.live).toBe(false); // and asking starts the reconnect
    await waitFor(() => state.listened === 2, 1_000);
    expect(state.listened).toBe(2);

    // What the first listener was sent proves nothing about the second, even
    // when it turns up on the second's connection.
    await waitFor(() => state.sent.length === 2, 1_000);
    state.deliver(state.channels[0], state.sent[0]);
    expect(watch.live).toBe(false);

    answer();
    await waitFor(() => watch.live === true, 1_000);
    expect(watch.live).toBe(true);
    watch.close();
    await store.close();
  });

  it("proves itself on a channel of its own, off the one that carries task ids", async () => {
    // Everything on cairnq_done is a task id to whoever listens there —
    // other stores, older SDKs, a consumer's own LISTEN. A probe sent on it
    // reached all of them as the id of a task that does not exist.
    const { executor, state } = pushing();
    const store = new PostgresStore(executor);
    await store.connect();
    const watch = store.taskDoneWatch("t1");
    await waitFor(() => watch.live === true);
    expect(state.channels).toEqual(["cairnq_probe"]);
    expect(state.subscribed).toContain("cairnq_probe");
    expect(state.subscribed).toContain("cairnq_done");
    watch.close();
    await store.close();
  });
});

describeBackends("a real store says whether it pushes", (backend) => {
  it("is live on Postgres once the listener proved itself, and never on SQLite", async () => {
    // The one part a fake executor cannot stand in for: that a notification
    // sent from the pool does come back on the listener's own connection.
    const client = await backend.client();
    const watch = client.store.taskDoneWatch("no-such-task");
    const pushes = backend.name === "postgres";
    await waitFor(() => watch.live === true, pushes ? 5_000 : 50);
    expect(watch.live === true).toBe(pushes);
    watch.close();
  });
});
