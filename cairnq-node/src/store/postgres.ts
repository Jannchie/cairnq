import { randomUUID } from "node:crypto";

import { SchemaMismatch } from "../errors.js";
import { loadMigrations, loadStatements } from "../sql.js";
import {
  checkProtocolVersion,
  COMMENT,
  type DoneWatch,
  type Fetch,
  NAMED,
  type Params,
  specialize,
  statementParams,
  TaskStore,
} from "./base.js";
import { ListenUnavailable, type PgExecutor, type PgSession } from "./pg-executor.js";
import { createPoolExecutor } from "./pg-pool.js";

// Notification channels, emitted by the 0003_notify trigger.
const QUEUED_CHANNEL = "cairnq_queued";
const DONE_CHANNEL = "cairnq_done";
// Where a listener is sent the proof that it delivers (see provePush). A
// channel of its own: everything on cairnq_done is a task id to whoever
// listens there, other SDK versions and a consumer's own LISTEN included.
const PROBE_CHANNEL = "cairnq_probe";

// Backoff between attempts to (re)establish the LISTEN subscription after a
// transient failure. Doubles per failure up to the cap; polling covers the gap.
const LISTENER_RETRY_MS = 1_000;
const LISTENER_RETRY_MAX_MS = 30_000;

const translated = new Map<string, { text: string; order: readonly string[] }>();

/**
 * The rewritten SQL and the order its `$n` slots must be filled in.
 *
 * Translates the protocol's named-parameter SQL (`:name`) into Postgres positional
 * placeholders (`$1`), collapsing each DISTINCT name to ONE slot — statements reuse
 * a name across CASE branches / IS NULL guards (e.g. list.sql). Which names count
 * as parameters is `statementParams`' decision, shared with the SQLite binding path
 * so the two can't disagree about, say, a `::type` cast.
 *
 * Memoized on the statement text, which is loaded once and never varies: this runs
 * on every query, including the worker's poll loop, for a result that cannot have
 * changed. Exported for unit testing.
 */
export function positionalStatement(sql: string): { text: string; order: readonly string[] } {
  let entry = translated.get(sql);
  if (!entry) {
    const order = statementParams(sql);
    const slot = new Map(order.map((name, i) => [name, i + 1])); // 1-based $n
    const text = sql
      .replace(COMMENT, "")
      .replace(NAMED, (_m, name: string) => `$${slot.get(name)}`);
    entry = { text, order };
    translated.set(sql, entry);
  }
  return entry;
}

/**
 * The statement's rewritten text plus this call's values, in slot order. Names the
 * statement does not use are simply not bound, so callers may pass a superset.
 */
export function toPositional(
  sql: string,
  params: Params,
): { text: string; values: unknown[] } {
  const { text, order } = positionalStatement(sql);
  return { text, values: order.map((n) => params[n]) };
}

/**
 * PostgresStore — the Postgres dialect of the shared cairnq-protocol SQL.
 *
 * Everything protocol-shaped lives in TaskStore; this file is only what Postgres
 * does differently: `:name` -> `$n` translation, the migration ledger, LISTEN
 * policy, and time taken from the DB clock (`now()`) instead of from the SDK,
 * which is what makes this backend multi-host — unlike SQLite it coordinates API
 * and worker processes across machines, with no shared clock to agree on. claim
 * uses FOR UPDATE SKIP LOCKED, so unlike SQLite it does not need
 * `claimable_probe` to keep idle workers off a write lock — it runs one anyway,
 * to keep an empty poll from costing a transaction plus a statement per
 * self-limiting name. JSON columns are jsonb (bound as JSON text, read back as
 * objects by rowToTask).
 *
 * What it deliberately does NOT own is the connection. Given a DSN it builds a
 * `pg` pool (see pg-pool.ts); given a PgExecutor it runs inside the caller's
 * session instead — no second driver, no second pool, and the caller's writes and
 * cairnq's can share one transaction.
 */
export class PostgresStore extends TaskStore {
  private readonly dsn: string | null;
  /** The caller's executor, if one was injected — never closed by this store. */
  private readonly provided: PgExecutor | null;
  /** Set once migrations have run and the protocol version checked out. */
  private executor: PgExecutor | null = null;
  private connecting: Promise<void> | null = null;
  /**
   * Bumped by close(). A doConnect that started before the bump must not publish
   * what it built: close() nulls `connecting` but does not await it, so an
   * in-flight connect outlives the close and would otherwise install an executor
   * — and, worse, a LISTEN connection — on a store nobody will close again. That
   * connection's socket keeps the process alive on its own.
   */
  private generation = 0;
  private readonly statements: Record<string, string>;

  // ------------------------------------------------------- LISTEN/NOTIFY state
  // The executor subscribes one dedicated connection to the trigger's two
  // channels and the probe's (see
  // 0003_notify.sql and the claimWake/taskDoneWake contract on TaskStore).
  // Failure to establish or keep it silently degrades the store to the base
  // class's plain polling. Held as the unsubscribe function, not the connection:
  // whose connection it is, is the executor's business.
  private listener: (() => void) | null = null;
  private listenerConnecting: Promise<void> | null = null;
  /** LISTEN is off for good: the store was closed, the executor does not support
   * it, or the server refused it (e.g. a transaction-mode pooler) —
   * deterministic, so retrying would fail the same way every time. */
  private listenerUnavailable = false;
  /** A failure to even connect is transient (network blip, server restarting):
   * retry, but not before this time, backing off so a down server is not
   * hammered from the poll loop. */
  private listenerRetryAt = 0;
  private listenerBackoffMs = LISTENER_RETRY_MS;
  // NB: these three are re-armed together by resetListenerState().
  /**
   * Whether the current listener has shown that it delivers — see provePush.
   * A subscription that was accepted is not one that works: a pooler in
   * transaction mode takes the LISTEN and hands the notifications to nobody.
   * Wakes do not wait for this (a wake that never comes costs one poll), but
   * `wait` trusts a live push with a ten times longer nap, and that it does
   * only on proof.
   */
  private pushProven = false;
  /** The payload the proof in flight is waiting to hear back. */
  private pushProbe: string | null = null;
  /** Queues notified while nobody was waiting; consumed by the next claimWake
   * so a wake that lands between polls is not lost. */
  private readonly pendingQueues = new Set<string>();
  /**
   * The queues some caller has actually waited on — the only ones worth
   * buffering into `pendingQueues`.
   *
   * Without it that buffer is a leak: every `cairnq_queued` notification lands in
   * it, and only claimWake consumes, and only the queues it names. A client-side
   * handle never calls claimWake at all, and a worker only ever names its own
   * queues — so a deployment whose queue names carry an identity (`user:1234`)
   * grows the set forever. This one is bounded by what this process claims from,
   * which is its own configuration.
   *
   * Registered from `claimSession` as well as from `claimWake`, so a worker's
   * queues are known from its first claim rather than from its first empty poll:
   * a notification landing between those two would otherwise be dropped, costing
   * a poll interval exactly when work has just arrived.
   *
   * The bound holds because a worker's queue list is its configuration. A caller
   * driving `claimWake`/`claim` with per-tenant queue names directly still
   * accumulates one entry per distinct name it passes.
   */
  private readonly wakeableQueues = new Set<string>();
  /** Wake callbacks by key: "queued" (broadcast) or "done:<task id>". */
  private readonly waiters = new Map<string, Set<() => void>>();

  /**
   * `source` is either a libpq connection string — this store then owns a `pg`
   * pool and requires the optional `pg` package — or a PgExecutor the caller
   * already has, which this store uses and never closes.
   */
  constructor(
    source: string | PgExecutor,
    private readonly opts: {
      max?: number;
      schema?: string;
      /** DSN path only: hears about idle pooled connections that failed — see
       * createPoolExecutor. An injected executor owns its own pool's errors. */
      onError?: (err: unknown) => void;
    } = {},
  ) {
    super();
    this.dsn = typeof source === "string" ? source : null;
    this.provided = typeof source === "string" ? null : source;
    this.statements = loadStatements("postgres");
  }

  async connect(): Promise<void> {
    await this.ensure();
  }

  async close(): Promise<void> {
    this.generation++; // disown any connect still in flight
    this.listenerUnavailable = true; // no revival after close
    this.dropListener();
    const executor = this.executor;
    this.executor = null;
    this.connecting = null;
    // An injected executor belongs to the caller, whose other work would not
    // survive cairnq closing it.
    if (executor && !this.provided) await executor.close();
  }

  private async ensure(): Promise<void> {
    if (this.executor) return;
    // Cache the in-flight connect so concurrent calls share one executor. On
    // failure, clear it so a later call retries instead of re-awaiting a
    // rejected promise.
    if (!this.connecting) {
      this.connecting = this.doConnect().catch((e) => {
        this.connecting = null;
        throw e;
      });
    }
    await this.connecting;
  }

  /**
   * A fresh connection gets a fresh verdict on LISTEN.
   *
   * Every path here connects lazily, so a store used again after close simply
   * reconnects — and without this it would reconnect permanently degraded to
   * polling, having decided "no push channel" about a connection that no longer
   * exists. The fields' initializers give the first state and doConnect calls
   * this for every later one, so the three cannot be re-armed by halves. Only
   * ever safe under doConnect's generation check.
   */
  private resetListenerState(): void {
    this.listenerUnavailable = false;
    this.listenerRetryAt = 0;
    this.listenerBackoffMs = LISTENER_RETRY_MS;
  }

  private async doConnect(): Promise<void> {
    const generation = this.generation;
    const executor =
      this.provided ??
      (await createPoolExecutor(this.dsn!, {
        max: this.opts.max,
        schema: this.opts.schema,
        onError: this.opts.onError,
      }));
    try {
      // Before migrations, which would otherwise create the very installation
      // this is trying to warn about.
      await this.checkSchema(executor);
      await this.applyMigrations(executor);
      checkProtocolVersion(await this.readProtocolVersion(executor));
      // Before publishing the executor, so no row is ever mapped against an
      // unmeasured wire form.
      this.jsonIsText = await this.detectJsonWireForm(executor);
    } catch (e) {
      // Never leak an executor we created; never close one we were handed.
      if (!this.provided) await executor.close().catch(() => {});
      throw e;
    }
    // Closed while we were connecting: this executor has no owner, so drop it
    // rather than publishing it. Nothing below may run — clearing
    // `listenerUnavailable` here is exactly how a closed store would end up with
    // a listener holding a socket forever.
    if (generation !== this.generation) {
      if (!this.provided) await executor.close().catch(() => {});
      throw new Error("store was closed while connecting");
    }
    this.executor = executor; // publish only a fully-migrated, version-checked executor
    this.resetListenerState();
    // Warm the LISTEN subscription in the background so the first idle sleep is
    // already wakeable. Fire-and-forget: failure just means polling.
    this.listenerReady();
  }

  /**
   * Refuse a connection pointed somewhere other than the deployment's cairnq.
   *
   * Two shapes, because `schema` means "the schema cairnq's tables live in" and
   * cairnq can either arrange that (it built the connection) or only check it
   * (the caller's executor did):
   *
   * - `schema` configured -> assert the connection actually resolves there. On
   *   the DSN path this is a cheap self-check; on an injected executor it is the
   *   only way to state the expectation at all.
   * - `schema` not configured -> the dangerous case is being about to create a
   *   SECOND installation while one already exists elsewhere in this database,
   *   which is exactly what a mismatched pair of SDKs does. Joining an existing
   *   installation is fine no matter what else is around, so the check is
   *   deliberately narrow: it fires only when this schema has no cairnq and some
   *   other schema does.
   *
   * That narrowness is what keeps it from crying wolf. Two applications each
   * running their own cairnq in their own schema are legitimate; the second one
   * to be set up trips this once, and saying `schema` explicitly — which such a
   * deployment should be doing anyway — is both the fix and the confirmation.
   */
  private async checkSchema(executor: PgExecutor): Promise<void> {
    // One row per installation; the statement's LEFT JOIN guarantees at least
    // one, so current_schema is readable even where cairnq lives nowhere yet.
    const rows = await executor.query(this.statements.installations, []);
    const current = (rows[0]?.current_schema as string | null) ?? null;
    const installations = rows
      .map((r) => r.schema as string | null)
      .filter((s): s is string => s != null);
    const wanted = this.opts.schema;

    if (wanted != null) {
      if (current !== wanted) {
        throw new SchemaMismatch(
          `cairnq is configured for schema ${JSON.stringify(wanted)} but this ` +
            `connection resolves to ${JSON.stringify(current)} — check the ` +
            `connection's search_path`,
        );
      }
      return;
    }
    // A search_path naming nothing that exists: there is no "here" to compare
    // against, and the migrations are about to fail with a clearer message.
    if (current === null) return;
    if (installations.length === 0 || installations.includes(current)) return;

    throw new SchemaMismatch(
      `cairnq tables already exist in schema ${installations.map((s) => JSON.stringify(s)).join(", ")} ` +
        `of this database, but this connection resolves to ${JSON.stringify(current)}, where there are ` +
        `none. Connecting would create a second, parallel installation that the other one can never see ` +
        `— an API and a worker split this way agree about everything except where, and no task crosses. ` +
        `Point this process at the same schema (\`schema\` option, or \`options=-c search_path=...\` in the ` +
        `DSN), or pass \`schema\` explicitly to confirm a separate installation is what you meant.`,
    );
  }

  private async applyMigrations(executor: PgExecutor): Promise<void> {
    // Under the cold-start lock: `create table if not exists` is not safe to
    // race, and processes starting together on an empty database do race it —
    // the loser fails on the catalog's unique index and its connect() throws.
    // The table lock below cannot cover this; it is a lock on this very table.
    await executor.tx(async (s) => {
      await s.exec(this.statements.lock_migrations);
      await s.exec(
        "create table if not exists cairnq_migrations " +
          "(name text primary key, applied_at_ms bigint not null)",
      );
    });
    for (const { name, sql } of loadMigrations("postgres")) {
      // Check and apply inside one transaction, with the table lock taken up
      // front: two processes cold-starting together would otherwise both see a
      // migration as unapplied and both run it.
      await executor.tx(async (s) => {
        await s.exec("lock table cairnq_migrations in exclusive mode");
        const applied = await s.query("select 1 from cairnq_migrations where name = $1", [name]);
        if (applied.length === 0) {
          await s.exec(sql); // multi-statement DDL (simple-query, no params)
          await s.query(
            "insert into cairnq_migrations (name, applied_at_ms) values " +
              "($1, (extract(epoch from now()) * 1000)::bigint)",
            [name],
          );
        }
      });
    }
  }

  /**
   * Whether this driver hands json/jsonb back as text, measured rather than
   * assumed.
   *
   * `pg` decodes jsonb by default; asyncpg hands back the text; an application's
   * own driver — or a `pg` with a type parser the application installed — may do
   * either, and an injected executor is exactly that case. The two are
   * indistinguishable from a value once it arrives (see rowToTask), so the
   * answer has to come from the driver itself.
   *
   * A JSON string is the probe because it is the only value whose two forms
   * differ: as text it arrives with its quotes (`"cairnq"`, 8 characters), as a
   * decoded value without them (`cairnq`, 6). One statement, once per connect.
   */
  private async detectJsonWireForm(s: PgSession): Promise<boolean> {
    const rows = await s.query(`select '"cairnq"'::jsonb as probe`, []);
    return rows[0]?.probe === '"cairnq"';
  }

  // Takes an explicit session: during doConnect the executor is not published
  // yet, so this cannot go through fetch(). The statement binds nothing.
  private async readProtocolVersion(s: PgSession): Promise<number> {
    const rows = await s.query(this.statements.protocol_version, []);
    return rows.length ? Number(rows[0].value) : 0;
  }

  async protocolVersion(): Promise<number> {
    await this.ensure();
    return this.readProtocolVersion(this.executor!);
  }

  // ------------------------------------------------------------ wake channel
  protected registerWakeable(queues: string[]): void {
    for (const q of queues) this.wakeableQueues.add(q);
  }

  async claimWake(queues: string[], timeoutMs: number): Promise<void> {
    this.registerWakeable(queues);
    if (!this.listenerReady()) return super.claimWake(queues, timeoutMs);
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      // Consume every pending notification for our queues; any hit wakes us.
      let hit = false;
      for (const q of queues) if (this.pendingQueues.delete(q)) hit = true;
      if (hit) return;
      const remaining = deadline - Date.now();
      if (remaining <= 0) return;
      // Broadcast wake: another queue's notification loops us back to waiting
      // with the remaining budget instead of waking the worker for nothing.
      await this.wakeOn("queued", remaining);
    }
  }

  taskDoneWake(taskId: string, timeoutMs: number): Promise<void> {
    if (!this.listenerReady()) return super.taskDoneWake(taskId, timeoutMs);
    return this.wakeOn(`done:${taskId}`, timeoutMs);
  }

  /**
   * `taskDoneWake` only hears a notification that lands while it is waiting,
   * and a wait loop spends part of every beat not waiting: it is reading the
   * status. A task that finished during that round trip notified nobody, and
   * the loop then slept its whole interval on a task that was already done —
   * up to `maxPollMs`, which callers raise precisely because they trust the
   * push. The watch is registered before the first read and remembers a
   * notification that arrives between waits, so the next `wait` returns at once
   * and the re-read sees the result.
   */
  taskDoneWatch(taskId: string): DoneWatch {
    this.listenerReady(); // start LISTEN now rather than at the first wait
    const key = `done:${taskId}`;
    let fired = false;
    const mark = () => {
      fired = true;
    };
    let set = this.waiters.get(key);
    if (!set) this.waiters.set(key, (set = new Set()));
    const peers = set;
    peers.add(mark);
    const delivering = () => this.listenerReady() && this.pushProven;
    return {
      // Asking also restarts a dropped listener, so a long wait that went back
      // to the tighter schedule returns to this one when the push does.
      get live() {
        return delivering();
      },
      wait: async (timeoutMs) => {
        // Without a live listener nothing was pushed, and a mark left by the
        // listener going away is not a reason to skip the sleep.
        if (!fired || !this.listenerReady()) await this.taskDoneWake(taskId, timeoutMs);
        // Whatever arrived up to here is covered by the read that follows.
        fired = false;
      },
      close: () => {
        peers.delete(mark);
        if (peers.size === 0 && this.waiters.get(key) === peers) this.waiters.delete(key);
      },
    };
  }

  /** A promise resolving on notification-or-timeout, deregistering either way.
   * The timer is unref'd: while a listener exists its socket keeps the process
   * alive, and dropListener wakes every waiter the moment it goes away. */
  private wakeOn(key: string, timeoutMs: number): Promise<void> {
    return new Promise((resolve) => {
      let set = this.waiters.get(key);
      if (!set) this.waiters.set(key, (set = new Set()));
      const peers = set;
      const waiter = () => {
        clearTimeout(timer);
        peers.delete(waiter);
        if (peers.size === 0) this.waiters.delete(key);
        resolve();
      };
      const timer = setTimeout(waiter, timeoutMs);
      timer.unref?.();
      peers.add(waiter);
    });
  }

  /** True once the LISTEN subscription is up; starts establishing it otherwise
   * (respecting the transient-failure backoff). Callers fall back to plain
   * polling until it is ready (or forever, if it can't be established) —
   * correctness never depends on it. */
  private listenerReady(): boolean {
    if (this.listener) return true;
    if (!this.listenerUnavailable && !this.listenerConnecting && Date.now() >= this.listenerRetryAt) {
      this.listenerConnecting = this.startListener();
    }
    return false;
  }

  private async startListener(): Promise<void> {
    try {
      const executor = this.executor ?? this.provided;
      // Not connected yet: transient by definition — doConnect calls back in.
      if (!executor) return;
      if (!executor.listen) {
        this.listenerUnavailable = true; // this executor will never push
        return;
      }
      let stop: () => void;
      try {
        stop = await executor.listen(
          [QUEUED_CHANNEL, DONE_CHANNEL, PROBE_CHANNEL],
          (channel, payload) => this.onNotification(channel, payload),
          // A dropped listener degrades to polling; the next wake reconnects.
          () => this.dropListener(),
        );
      } catch (e) {
        if (e instanceof ListenUnavailable) {
          // Deterministic (e.g. a transaction-mode pooler): off for good rather
          // than a reconnect loop that cannot succeed. Polling covers it.
          this.listenerUnavailable = true;
          return;
        }
        // Could not establish it — transient. Schedule a backed-off retry;
        // polling covers the gap.
        this.listenerRetryAt = Date.now() + this.listenerBackoffMs;
        this.listenerBackoffMs = Math.min(LISTENER_RETRY_MAX_MS, this.listenerBackoffMs * 2);
        return;
      }
      if (this.listenerUnavailable) {
        stop(); // closed while we were subscribing
        return;
      }
      this.listener = stop;
      this.listenerBackoffMs = LISTENER_RETRY_MS;
      // A task that finished while the subscription was still coming up
      // notified nobody. A watch opened in that time would otherwise sleep
      // its first whole interval on a push that has already gone by, so each
      // is marked: its next wait returns at once and the status is read again.
      for (const [key, set] of this.waiters) {
        if (key.startsWith("done:")) for (const w of [...set]) w();
      }
      // Not awaited: the proof is a query on the pool, which may be a long
      // time coming, and a listener that drops meanwhile reconnects only
      // once this start-up has returned. It never rejects.
      void this.provePush(executor);
    } catch {
      // Anything unexpected (e.g. `pg` failed to load): off for good rather
      // than a retry loop that cannot succeed.
      this.listenerUnavailable = true;
    } finally {
      this.listenerConnecting = null;
    }
  }

  /**
   * Have the new listener show that it delivers: send a notification through
   * the executor — another connection — and count the push as proven once the
   * listener hands that payload back. Sent from the listener's own connection
   * it would prove nothing, since a pooler returns a session's own
   * notifications along with the reply.
   *
   * There is no timeout to tune. A proof that never arrives leaves the push
   * unproven for the life of this listener, and `wait` on the schedule it has
   * without a push. Other stores on the channel hear a payload that is not
   * the one they sent and ignore it.
   */
  private async provePush(executor: PgExecutor): Promise<void> {
    const probe = `probe:${randomUUID()}`;
    this.pushProven = false;
    this.pushProbe = probe;
    try {
      await executor.query("select pg_notify($1, $2)", [PROBE_CHANNEL, probe]);
    } catch {
      // Unproven is the safe side: the tighter schedule stays.
    }
  }

  private onNotification(channel: string, payload: string | undefined): void {
    if (channel === PROBE_CHANNEL) {
      // Only the proof this listener is waiting for counts: another store's,
      // or one sent to a listener this store has since replaced, does not.
      if (payload != null && payload === this.pushProbe) {
        this.pushProbe = null;
        this.pushProven = this.listener !== null;
      }
      return;
    }
    let key: string;
    if (channel === QUEUED_CHANNEL && payload) {
      // Buffered only for a queue someone waits on — see wakeableQueues.
      if (this.wakeableQueues.has(payload)) this.pendingQueues.add(payload);
      key = "queued";
    } else if (channel === DONE_CHANNEL && payload) {
      key = `done:${payload}`;
    } else {
      return;
    }
    const set = this.waiters.get(key);
    // A waiter only deletes itself, which Set iteration tolerates — no copy.
    if (set) for (const w of set) w();
  }

  private dropListener(): void {
    const stop = this.listener;
    this.listener = null;
    this.pushProven = false;
    this.pushProbe = null;
    stop?.();
    // Release everyone promptly; their fallback poll takes over.
    for (const set of [...this.waiters.values()]) for (const w of [...set]) w();
  }

  // ------------------------------------------------------------ dialect seam
  protected async fetch(name: string, params: Params): Promise<any[]> {
    await this.ensure();
    const { text, values } = toPositional(specialize(this.statements[name], params), params);
    return this.executor!.query(text, values);
  }

  protected async tx<T>(fn: (fetch: Fetch) => Promise<T>): Promise<T> {
    await this.ensure();
    return this.executor!.tx((s) => fn(this.boundFetch(s)));
  }

  protected async txWithSession<T>(
    fn: (fetch: Fetch, session: PgSession) => Promise<T>,
  ): Promise<T> {
    await this.ensure();
    return this.executor!.tx((s) => fn(this.boundFetch(s), s));
  }

  /** A Fetch that runs the protocol's statements on one particular session. */
  private boundFetch(s: PgSession): Fetch {
    return async (name, params) => {
      const { text, values } = toPositional(specialize(this.statements[name], params), params);
      return s.query(text, values);
    };
  }
}
