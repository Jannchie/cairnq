import { newId } from "../ids.js";
import {
  AlreadyExists,
  errorEnvelope,
  LostLease,
  ProtocolVersionMismatch,
  SerializationError,
  UnsupportedBackend,
} from "../errors.js";
import {
  isTerminalStatus,
  rowToRef,
  rowToTask,
  STATUSES,
  type Task,
  type TaskRef,
  type TaskStatus,
} from "../models.js";
import { type BackpressureOptions, QueueDepthGate } from "../backpressure.js";
import { rowToWorker, type WorkerInfo } from "../presence.js";

/**
 * Whether `JSON.stringify` would write this object without its contents.
 *
 * Every such value serializes to `{}` — or, for a typed array, to an object
 * keyed by index — with everything it actually held silently gone. A handler
 * that returns a `Map` would otherwise record `{}` as the task's result:
 * succeeded, no error, and nothing left to recover the value from. That is the
 * same class of silent mangle as `NaN` becoming `null`, so it is refused the
 * same way.
 *
 * Structural rather than a list of built-in names, because a list is only ever
 * as current as the day it was written. An enumeration of `Map`/`Set`/`Promise`/
 * the typed arrays already missed `Float16Array` (ES2025, and `engines` here is
 * node >=22), `Blob`, `Headers`, `URLSearchParams`, and — unfixably, since its
 * tag is plain `[object Object]` — a class whose state is all private fields.
 * The rule below catches those, and whatever the platform adds next, with
 * nothing to maintain:
 *
 * - **A non-plain object with no own enumerable properties.** Its state lives
 *   somewhere `JSON.stringify` cannot reach (internal slots, private fields, a
 *   host binding), so `{}` is all that would be written. A *plain* `{}` is
 *   deliberately exempt: an empty object is a value, not a loss.
 * - **Any `ArrayBuffer` view.** A typed array writes its indices as string keys
 *   and reads back as an object, not an array — non-empty, so the first rule
 *   does not see it.
 *
 * A class instance that carries ordinary properties still crosses: those
 * properties are exactly what gets written, and nothing is lost. `Date` never
 * reaches here at all — `toJSON` has already replaced it with its ISO string by
 * the time a replacer is called, which is also why `toJSON` remains the escape
 * hatch for anything that wants to define its own JSON form.
 */
function emptiesItselfOut(v: object): boolean {
  if (ArrayBuffer.isView(v)) return true;
  const proto = Object.getPrototypeOf(v);
  // Plain and null-prototype objects are the two shapes whose own enumerable
  // properties ARE their contents, so an empty one is honestly empty.
  if (proto === Object.prototype || proto === null) return false;
  return Object.keys(v).length === 0;
}

const rejectMangled = function (this: unknown, _key: string, v: unknown): unknown {
  if (typeof v === "number" && !Number.isFinite(v)) {
    throw new SerializationError(`non-finite number ${v} is not JSON-serializable`);
  }
  // In an array these become the literal `null` (in an object they are merely
  // omitted, the JS idiom for "absent") — the twin SDK would read back a null
  // the caller never wrote.
  if (Array.isArray(this) && (v === undefined || typeof v === "function" || typeof v === "symbol")) {
    throw new SerializationError(`${typeof v} inside an array is not JSON-serializable`);
  }
  if (v !== null && typeof v === "object" && !Array.isArray(v) && emptiesItselfOut(v)) {
    const name = (v as { constructor?: { name?: string } }).constructor?.name ?? "object";
    throw new SerializationError(
      `${name} carries nothing JSON.stringify can see and would be written as an empty object`,
    );
  }
  return v;
};

/** Encode a value for a protocol JSON column, raising SerializationError on
 * anything JSON cannot represent. Refuses what JSON.stringify would silently
 * mangle: NaN/Infinity anywhere, undefined/function/symbol inside an array, a
 * top-level undefined that disappears entirely, and the objects that would be
 * written as an empty one (see emptiesItselfOut) — either way the twin SDK
 * reads back something other than what the caller meant. The Python SDK rejects
 * the same classes of value; see its dump_json. */
export function dumpJson(value: unknown): string {
  let text: string | undefined;
  try {
    text = JSON.stringify(value);
  } catch (err) {
    // BigInt or a circular structure.
    throw new SerializationError(err instanceof Error ? err.message : String(err));
  }
  if (text === undefined) {
    throw new SerializationError(`value of type ${typeof value} is not JSON-serializable`);
  }
  // Every mangled value betrays itself in the output, so the strict pass — which
  // forfeits V8's native stringifier — runs only when one of its traces is
  // there: `null` for a mangled scalar, `{}` for an opaque container emptied
  // out, `{"0":` for a typed array rewritten as an index-keyed object. Each is a
  // superset (a payload carrying an empty object, or a literal "0" key, merely
  // pays for a second pass that then finds nothing), and together they are
  // exhaustive over everything rejectMangled rejects. Measured on a null-free
  // payload the three checks cost ~20% of the encode, against ~130% for running
  // the replacer unconditionally.
  //
  // The second pass builds a whole string and throws it away, so a hit costs
  // 2.4x the encode (211us against 87us on a 42KB payload) where a validating
  // WALK would cost 28us. It stays a second stringify anyway, twice over: a walk
  // would have to reproduce seven of JSON.stringify's traversal semantics by
  // hand — toJSON applied before the replacer sees a value, boxed primitives,
  // sparse arrays, own-enumerable ordering, getters called once each, and a
  // cycle guard the native pass does not need here but a walk would (an impure
  // getter can introduce a cycle the first pass did not see, where stringify
  // throws and a walk recurses forever) — and a divergence between the two is
  // either a false rejection or the silent-data-loss bug coming back. It is also
  // the wrong thing to optimise: every dumpJson sits next to a durable write, so
  // 124us is noise beside the transaction it precedes. Revisit only with a
  // profile showing this in double digits of submit latency, and pair any walk
  // with a differential test asserting the two agree over generated values.
  //
  // The `{}` trace cannot be narrowed, either: an emptied-out Map and a
  // legitimate empty object are byte-identical in the output.
  if (text.includes("null") || text.includes("{}") || text.includes('{"0":')) {
    JSON.stringify(value, rejectMangled);
  }
  return text;
}

const SUPPORTED_PROTOCOL_MAJOR = 1;

/** Refuse to run against a store whose protocol major this SDK does not speak.
 * The supported major is a protocol fact, not a dialect one — every backend
 * checks it here so the constant can't fork per store. */
export function checkProtocolVersion(version: number): void {
  if (version !== SUPPORTED_PROTOCOL_MAJOR) {
    throw new ProtocolVersionMismatch(
      `storage protocol_version=${version}, SDK supports ${SUPPORTED_PROTOCOL_MAJOR}`,
    );
  }
}

// CONFLICTS is the canonical declaration; the type derives from it so the
// runtime guard in submit() and the type can't drift apart (same pattern as
// STATUSES/TaskStatus in models.ts).
const CONFLICTS = ["reuse", "reuse-succeeded", "reject", "replace"] as const;
export type Conflict = (typeof CONFLICTS)[number];

/**
 * Whether a keyed submit's strategy accepts the task the key already points at.
 *
 * Both reuse strategies deduplicate work that is still in play — that is what a
 * key is for, and the answer cannot depend on the outcome of a task that has no
 * outcome yet. They differ only on what a *finished* task means: `reuse` treats
 * the key as free again, while `reuse-succeeded` reads a succeeded task as a
 * cached result. Neither ever hands back a failed or canceled one, which would
 * poison the key for every later submit (see PROTOCOL.md "Key conflict").
 *
 * A running task whose cancellation has been requested is the same case one
 * step earlier: cancel wins over every outcome, so it can only end `canceled`,
 * and handing it back would give the caller a task that is already lost.
 */
function reusable(conflict: Conflict, status: TaskStatus, cancelRequested = false): boolean {
  if (conflict === "replace") return false;
  if (!isTerminalStatus(status)) return !cancelRequested;
  return conflict === "reuse-succeeded" && status === "succeeded";
}

/** A subscription to one task going terminal — see `TaskStore.taskDoneWatch`. */
export interface DoneWatch {
  /** Resolves when the task may have gone terminal, or after `timeoutMs`. */
  wait(timeoutMs: number): Promise<void>;
  /** Stop watching. Required: a watch holds a registration until closed. */
  close(): void;
  /** Whether a push channel is delivering this task's completion right now.
   * `wait` backs off further between reads while it is, so say `true` only
   * when a completion will cut `wait` short. Optional: a watch that does not
   * say is one that is not pushed. */
  readonly live?: boolean;
}

/** The queue a submit lands on when it names none. Owned here, where the
 * default is applied, so nothing above has to re-derive it. */
export const DEFAULT_QUEUE = "default";

export interface SubmitInput {
  name: string;
  /** A TaskDef cannot describe the payload or result of a different name. */
  requireSameName?: boolean;
  payload: unknown;
  queue?: string;
  key?: string | null;
  conflict?: Conflict;
  maxAttempts?: number;
  priority?: number;
  metadata?: unknown;
  parentId?: string | null;
  rootId?: string | null;
  correlationId?: string | null;
  /** Run no earlier than this many ms from now. */
  delayMs?: number;
  /** Fail the task as `expired` if no worker has started it this many ms from
   * now. Counted from submit, like `delayMs`, so it must exceed it. */
  expiresInMs?: number;
}

export interface CancelOptions {
  /** Cancel only a task no worker has: a running one is left untouched and
   * the call resolves null, decided in the same statement as the cancel. */
  ifQueued?: boolean;
}

export interface ListInput {
  status?: TaskStatus | null;
  queue?: string | null;
  name?: string | null;
  rootId?: string | null;
  correlationId?: string | null;
  /**
   * The cursor: only tasks older than this id — pass the id of the last task of
   * the previous page to get the next one. Prefer it to `offset`, which reads
   * and discards every row it skips and can repeat or miss a task when others
   * are submitted between two pages.
   */
  beforeId?: string | null;
  limit?: number;
  offset?: number;
}

/** Validate a purge's inputs. Shared with RetentionSweeper, which fail-fasts at
 * construction on the same rules an hourly sweep would otherwise only surface
 * through its onError hook — one statement of the rules, two callers. */
export function validatePurgeInput(input: PurgeInput): void {
  if (input.olderThanMs != null && (!Number.isFinite(input.olderThanMs) || input.olderThanMs < 0)) {
    throw new Error(`olderThanMs must be >= 0, got ${input.olderThanMs}`);
  }
  if (input.limit != null && input.limit < 1) {
    throw new Error(`limit must be >= 1, got ${input.limit}`);
  }
  // Terminal only: purge never deletes live work, so accepting `queued` here
  // would be accepting a filter that silently matches nothing.
  if (input.status != null && !isTerminalStatus(input.status)) {
    throw new Error(`status must be terminal, got ${input.status}`);
  }
}

export interface PurgeInput {
  olderThanMs?: number;
  /** Restrict the sweep to one queue. Absent means every queue.
   *
   * The same tiering argument as `status`, one level up: a single installation
   * is how this project recommends two languages coordinate, so it routinely
   * carries two workloads whose rows have nothing to do with each other's
   * lifetimes — an RPC result read once, a durable job's log kept for a week.
   * Without this the shorter-lived queue sets the retention for both. */
  queue?: string;
  /** Restrict the sweep to one terminal status. Retention needs are tiered —
   * succeeded rows are spent once their result is consumed, failed ones are
   * worth keeping for diagnosis — and without this the shortest-lived tier
   * sets the retention for every row. Absent means all terminal statuses. */
  status?: TaskStatus;
  /** Restrict the sweep to one task name. Absent means all names. */
  name?: string;
  limit?: number;
}

export type Params = Record<string, unknown>;
/** Runs one named protocol statement and returns its rows. */
export type Fetch = (name: string, params: Params) => Promise<any[]>;

export const LEASE_EXPIRED_ERROR_JSON = dumpJson(
  errorEnvelope({
    type: "LeaseExpired",
    code: "lease_expired",
    message: "task lease expired and max attempts reached",
    retryable: false,
  }),
);

/** What a queued task becomes when its `expiresInMs` passes unclaimed. Not
 * retryable: the automatic retries are for attempts, and this task never got
 * one in time. */
export const EXPIRED_ERROR_JSON = dumpJson(
  errorEnvelope({
    type: "Expired",
    code: "expired",
    message: "task was not started before its deadline",
    retryable: false,
  }),
);

/** Strips SQL line comments, so a `:name` in a header comment isn't a parameter. */
export const COMMENT = /--[^\n]*/g;
/** A `:name` placeholder. The lookbehind spares Postgres `::type` casts. */
export const NAMED = /(?<!:):(\w+)/g;

/**
 * An optional filter: `(:p is null or col = :p)`, with the `::type` cast the
 * Postgres dialect adds to pin the parameter's type. The back-reference is what
 * keeps it from matching anything else — both halves must name the same
 * parameter. claim's `(:names is null or name in (…))` deliberately does not
 * match: a list-valued filter is a different problem, and claim_one_name.sql is
 * its answer.
 *
 * `<` is accepted beside `=` for list's cursor, `(:before_id is null or id <
 * :before_id)`: the same defect with a range in place of a point. Left in its
 * optional form the cursor is checked against every row the scan passes instead
 * of being where the scan starts.
 */
const OPTIONAL_FILTER = /\(:(\w+)(?:::[\w[\]]+)? is null or (\S+) (=|<) :\1\)/g;

// Statement text is loaded once at construction and never varies, so the parse is
// memoized on it: every dialect's binding path runs on each query, and re-scanning
// the SQL each time would put a regex sweep on the worker's poll loop.
const paramCache = new Map<string, readonly string[]>();
// Same argument for the specialized texts, which vary only by WHICH filters a
// caller supplied — a small, bounded set per statement, reached within the first
// few calls and constant thereafter.
const specialCache = new Map<string, string>();

/**
 * The statement as it should run for these arguments: every optional filter the
 * caller actually supplied rewritten to an equality.
 *
 * `(:p is null or col = :p)` cannot use an index. SQLite plans a statement when
 * it is prepared, before any parameter has a value, so it must plan for both
 * branches and settles for a scan; that is not a tuning detail but the whole
 * difference between `list(root_id=…)` seeking cairnq_tasks_root_idx and reading
 * the table. Postgres re-plans with the values for a statement's first
 * executions and folds the branch away on its own, so this is a no-op there —
 * but it costs nothing, and one behaviour is easier to reason about than two.
 *
 * Filters the caller did NOT supply are left alone rather than removed: a
 * constant-true term costs a per-row evaluation the planner mostly discards, and
 * leaving them keeps the parameter set identical to the file's, so the binding
 * path below needs to know nothing about any of this.
 */
export function specialize(sql: string, params: Params): string {
  let active = "";
  for (const [, name] of sql.matchAll(OPTIONAL_FILTER)) {
    if (params[name] != null) active += name + ",";
  }
  if (!active) return sql;
  // "\u0000" delimits: the names run together with no separator otherwise, and
  // ("a," + "b,SELECT") and ("a,b," + "SELECT") would be one cache entry.
  const key = active + "\u0000" + sql;
  let out = specialCache.get(key);
  if (out === undefined) {
    out = sql.replace(OPTIONAL_FILTER, (whole, name: string, column: string, op: string) =>
      params[name] != null ? `${column} ${op} :${name}` : whole,
    );
    specialCache.set(key, out);
  }
  return out;
}

/**
 * The parameter names a statement binds, in first-appearance order.
 *
 * Callers pass a superset of parameters and each dialect takes what its own SQL
 * asks for — that is what lets one call site serve both dialects even though e.g.
 * SQLite binds `:lease_until_ms` where Postgres binds `:lease_ms`. This is the one
 * place that decides what counts as a parameter; both dialects' binding goes
 * through it.
 */
export function statementParams(sql: string): readonly string[] {
  let names = paramCache.get(sql);
  if (!names) {
    const seen = new Set<string>();
    for (const m of sql.replace(COMMENT, "").matchAll(NAMED)) seen.add(m[1]);
    names = [...seen];
    paramCache.set(sql, names);
  }
  return names;
}

/**
 * The storage seam.
 *
 * A backend supplies three things: how to run one protocol statement, how to run
 * several inside a transaction, and how its dialect binds parameters. Everything
 * above that — the submit conflict branches, the *_by_key lookups, the
 * recover-then-claim sequence, the ownership-checked writes — lives here once,
 * because those are protocol decisions rather than storage decisions. Keeping
 * them in one place is what stops SQLite and Postgres from drifting apart in
 * behavior; the shared SQL already stops them from drifting in wording.
 */
export abstract class TaskStore {
  /** Set by useBackpressure; null means submit is ungated. */
  private gate: QueueDepthGate | null = null;

  // ------------------------------------------------------------ dialect seam
  abstract connect(): Promise<void>;
  abstract close(): Promise<void>;
  abstract protocolVersion(): Promise<number>;

  /** Run one protocol statement outside a transaction, connecting if needed. */
  protected abstract fetch(name: string, params: Params): Promise<any[]>;
  /**
   * Run several statements atomically; `fn` receives a Fetch bound to the txn.
   *
   * A backend may invoke `fn` more than once, retrying the transaction after a
   * transient failure (SQLite does, on write-lock contention). So `fn` must be
   * replayable: derive nothing inside it that the caller cannot derive twice —
   * build ids and payloads before opening the transaction, not within it.
   */
  protected abstract tx<T>(fn: (fetch: Fetch) => Promise<T>): Promise<T>;

  /**
   * `tx`, but also handing `fn` the driver's own session so the CALLER can run
   * their statements in the same transaction as the protocol's.
   *
   * This is what lets a task's settlement and the rows that task produced commit
   * together. Without it the two are separate transactions and there is a window
   * where the work is durable but the task still reads as unfinished — a crash
   * there costs a full recomputation on retry, and for non-idempotent work costs
   * more than that.
   *
   * Optional, because the session type is the driver's, not the protocol's: a
   * store that has no session worth handing out simply does not implement it and
   * `completeIn` reports that. Postgres implements it; SQLite does not.
   */
  protected txWithSession?<T>(fn: (fetch: Fetch, session: unknown) => Promise<T>): Promise<T>;

  /**
   * Tell a store with a push channel which queues this process will wait on, so
   * it can buffer their notifications and ignore everyone else's. Optional: a
   * store without a push channel has nothing to buffer.
   */
  protected registerWakeable?(queues: string[]): void;

  /**
   * Whether it is worth opening the claim transaction at all — the read-only
   * `claimable_probe`, which every dialect ships.
   *
   * Both dialects want it, for different reasons: SQLite so an idle worker never
   * takes its single write lock and idle workers stop serializing against each
   * other, Postgres so an empty poll costs one statement instead of a
   * transaction plus `recover_leases` plus one claim statement per
   * self-limiting name. Neither reason is dialect-specific enough to live in a
   * dialect: what differs is the SQL, which is where the protocol keeps dialect
   * differences already. A backend whose probe would cost more than the claim it
   * guards overrides this with `return true`.
   */
  protected async hasClaimableWork(params: Params): Promise<boolean> {
    const rows = await this.fetch("claimable_probe", params);
    return Boolean(rows[0]?.has_work);
  }

  // ------------------------------------------------------------ wake channel
  // Wake-or-timeout contract (PROTOCOL.md "Push wakeups"): resolve when the
  // watched event may have happened, or after timeoutMs at the latest. The
  // default is a plain sleep — polling IS the wake mechanism; a dialect with a
  // push channel (PostgresStore, LISTEN/NOTIFY) resolves earlier.

  /** Resolves when a task may have become claimable on one of `queues`. The
   * timer is unref'd: the worker races this against its own stop-aware, ref'd
   * sleep, so it must neither hold the process open nor need clearing. */
  claimWake(_queues: string[], timeoutMs: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, timeoutMs).unref?.());
  }

  /** Resolves when `taskId` may have gone terminal. Plain ref'd sleep —
   * pollWait awaits it directly, so it is what keeps the process alive. */
  taskDoneWake(_taskId: string, timeoutMs: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, timeoutMs));
  }

  /**
   * Start watching `taskId` for its terminal transition, ahead of the first
   * status read. `wait` is `taskDoneWake` that also returns at once when the
   * transition was pushed since the previous `wait` returned — which is when the
   * caller was busy probing, the one moment a wake-only API cannot cover. With
   * no push channel there is nothing to miss, and this is the plain sleep.
   */
  taskDoneWatch(taskId: string): DoneWatch {
    return {
      wait: (timeoutMs) => this.taskDoneWake(taskId, timeoutMs),
      close: () => {},
      live: false,
    };
  }

  // --------------------------------------------------------------- internals
  /**
   * Whether this store's driver hands JSON columns back as text.
   *
   * Declared by the store rather than sniffed per value, because for a JSON
   * *string* the two wire forms are indistinguishable: the text form of
   * `"hello"` and the decoded form of `"hello"` are both strings, and treating
   * the decoded one as text parses it twice — `"s3://…"` threw, `"42"` came back
   * as the number 42. See rowToTask.
   *
   * True is the SQLite answer and the safe default: its JSON columns are TEXT,
   * always. PostgresStore replaces it with what its driver actually does, which
   * it measures rather than assumes — an injected executor's driver is the
   * application's choice, not cairnq's.
   */
  protected jsonIsText = true;

  /** rowToTask, told this store's wire form. Every row in this class goes
   * through here so no call site has to remember to pass it. */
  private toTask(row: any): Task {
    return rowToTask(row, this.jsonIsText);
  }

  /**
   * An ownership-checked worker write (heartbeat/progress/succeed/complete/fail).
   * Each statement's WHERE pins the row to `running`, this worker and — when the
   * caller names one — this attempt, so 0 rows back means the task is no longer
   * this attempt's: recovered, re-claimed, or settled. Every such write reports
   * it the same way.
   *
   * The lease's clock is not part of it. A lease that ran out but that nobody
   * has recovered still belongs to the attempt that held it, and refusing its
   * write would throw finished work away for a redelivery nobody asked for.
   * `attempt` is the fence that makes that safe: without it a handler left over
   * from an earlier attempt could write against a later one claimed under the
   * same worker id. TaskContext always passes it; it is optional here so a
   * caller driving the store directly is not broken by its absence, and gets
   * the (running, worker) check alone.
   */
  private async ownedWrite(name: string, taskId: string, params: Params): Promise<Task> {
    const rows = await this.fetch(name, params);
    if (!rows.length) throw new LostLease(taskId);
    return this.toTask(rows[0]);
  }

  // An instance method, unlike oneRef: mapping a Task reads this store's JSON
  // wire form, and a TaskRef has no JSON column to read.
  private one(rows: any[]): Task | null {
    return rows.length ? this.toTask(rows[0]) : null;
  }

  private static oneRef(rows: any[]): TaskRef | null {
    return rows.length ? rowToRef(rows[0]) : null;
  }

  // ------------------------------------------------------------- client side
  /**
   * Bound how deep a queue may get before `submit` blocks. Off unless set.
   *
   * It hangs here rather than on `CairnQ` because the store is the one choke
   * point every submit passes through — a handler spawning children via
   * `TaskContext.submit` is the shape most likely to outrun its workers, and
   * gating only the client would leave exactly that path unbounded.
   */
  useBackpressure(opts: BackpressureOptions): void {
    this.gate = new QueueDepthGate(this, opts);
  }

  async submit(input: SubmitInput): Promise<Task> {
    const id = newId("task");
    const ins: Params = {
      id,
      name: input.name,
      queue: input.queue ?? DEFAULT_QUEUE,
      payload: dumpJson(input.payload ?? {}),
      metadata: dumpJson(input.metadata ?? {}),
      max_attempts: input.maxAttempts ?? 3,
      priority: input.priority ?? 0,
      delay_ms: input.delayMs ?? 0,
      expires_in_ms: input.expiresInMs ?? null,
      parent_id: input.parentId ?? null,
      root_id: input.rootId ?? id,
      correlation_id: input.correlationId ?? null,
    };
    const key = input.key ?? null;
    const conflict = input.conflict ?? "reuse";
    // Validate up front: untyped callers otherwise only hit the strategy branch
    // on the second submit of a key, deep inside the transaction.
    if (!CONFLICTS.includes(conflict)) {
      throw new Error(`unknown conflict strategy: ${conflict}`);
    }
    // maxAttempts < 1 would still run once (claim increments before the check),
    // a silently different meaning than the number says; a negative delay is
    // always a mistake. Both fail loudly instead. Only supplied values are
    // checked — the defaults live in the params object alone.
    if (input.maxAttempts != null && input.maxAttempts < 1) {
      throw new Error(`maxAttempts must be >= 1, got ${input.maxAttempts}`);
    }
    if (input.delayMs != null && input.delayMs < 0) {
      throw new Error(`delayMs must be >= 0, got ${input.delayMs}`);
    }
    // A deadline at or before the task's own start could never be met: the
    // task would be submitted only to expire. That is a mistake, not a request.
    if (input.expiresInMs != null && input.expiresInMs <= (input.delayMs ?? 0)) {
      throw new Error(
        `expiresInMs must be > delayMs (${input.delayMs ?? 0}), got ${input.expiresInMs}`,
      );
    }
    // After validation and before the first write: bad arguments should fail
    // now, not after waiting out a full queue. Reads the resolved queue, so the
    // gate cannot throttle one queue while the row lands on another.
    if (await this.gatedInsert(ins.queue as string, key, conflict)) {
      await this.gate?.acquire(ins.queue as string);
    }
    if (key === null) return this.toTask((await this.fetch("insert_task", ins))[0]);

    // A key makes submit a read-then-write, so it has to be one transaction —
    // opened by taking the key's lock, because on Postgres the transaction alone
    // is not enough: concurrent same-key submits must not both see "no existing
    // task" (see lock_key.sql; on SQLite it is a no-op).
    return this.tx(async (fetch) => {
      await fetch("lock_key", { key });
      const existing = (await fetch("get_key", { key })) as { task_id: string }[];
      if (existing.length) {
        // Read the task itself before branching: a concurrent purge (which
        // takes no key lock) may have deleted it — cascading the key row away —
        // between our statements' snapshots. A vanished task means the key is
        // free after all, whatever the strategy.
        let current = (await fetch("get", { id: existing[0].task_id }))[0];
        // A queued task past its deadline is finished in every way but the
        // row: no worker will run it, and the sweep that says so runs only
        // when a worker polls. Settle it here, so the strategy decides on
        // what the task is — reusing it would hand the caller a task that
        // can only fail as expired, and replacing it would record a cancel
        // nobody asked for.
        if (
          conflict !== "reject" &&
          current?.status === "queued" &&
          current.expires_at_ms != null
        ) {
          // This one task, and waiting for its row: the sweep skips a row a
          // worker is settling right now, which would read back as queued.
          // The depth gate let this submit through as a reuse; the row it
          // inserts takes the place of the one settled here, so the queue
          // is no deeper for it — unless the resubmit names another queue,
          // which then gets one row the gate did not see (the limit is
          // soft; see QueueDepthGate).
          await fetch("expire_one", {
            id: existing[0].task_id,
            expired_error: EXPIRED_ERROR_JSON,
          });
          current = (await fetch("get", { id: existing[0].task_id }))[0];
        }
        if (current) {
          if (conflict === "reject") throw new AlreadyExists(key);
          const doomed = current.cancel_requested_at_ms != null;
          if (reusable(conflict, current.status as TaskStatus, doomed)) {
            if (input.requireSameName && current.name !== input.name) {
              throw new AlreadyExists(key, {
                actual: String(current.name),
                expected: input.name,
              });
            }
            return this.toTask(current);
          }
          // The strategy declined the recorded task, so the key repoints to the
          // fresh one inserted below. Cancel only what is still live: a terminal
          // task has nothing to stop, and cancelling it would rewrite a settled
          // row (and hand a `canceled` back to whoever is waiting on it).
          if (!isTerminalStatus(current.status as TaskStatus)) {
            await fetch("cancel", { id: existing[0].task_id, if_queued: false });
          }
        }
      }
      const row = (await fetch("insert_task", ins))[0];
      await fetch("upsert_key", { key, task_id: id });
      return this.toTask(row);
    });
  }

  /**
   * Whether this submit has to wait at the depth gate: only if the queue is
   * gated and the submit is going to add a row to it.
   *
   * A keyed submit often adds nothing — `reuse` hands back the task already
   * under the key, `reject` raises — and making those wait out a full queue
   * charges a caller for depth it does not add: a de-duplicated resubmit would
   * block for `maxQueueWaitMs` and then raise QueueFull about a row it was never
   * going to insert. So the key is looked up first, with the status-only read
   * — which carries the cancel request too, as a running task that has one is
   * not handed back and the submit inserts after all.
   *
   * It is a hint, not the decision: the transaction in `submit` re-reads under
   * the key's lock and has the last word. If the task under the key finishes or
   * is purged in between, the insert that follows was not gated — one row past a
   * limit that is soft to begin with (see QueueDepthGate).
   */
  private async gatedInsert(queue: string, key: string | null, conflict: Conflict): Promise<boolean> {
    if (this.gate?.limitFor(queue) == null) return false;
    if (key === null || conflict === "replace") return true;
    const current = (await this.fetch("get_status_by_key", { key }))[0];
    if (!current) return true;
    const doomed = current.cancel_requested_at_ms != null;
    return conflict !== "reject" && !reusable(conflict, current.status as TaskStatus, doomed);
  }

  async get(taskId: string): Promise<Task | null> {
    return this.one(await this.fetch("get", { id: taskId }));
  }

  async getByKey(key: string): Promise<Task | null> {
    return this.one(await this.fetch("get_by_key", { key }));
  }

  /** The wait loop's probe: id + status alone, so polling a task with a large
   * payload does not re-read and re-parse that payload on every beat. */
  async getStatus(taskId: string): Promise<TaskRef | null> {
    return TaskStore.oneRef(await this.fetch("get_status", { id: taskId }));
  }

  /** getStatus, following a key instead of an id — re-resolved per call, so a
   * `replace` moves the probe onto the new task. */
  async getStatusByKey(key: string): Promise<TaskRef | null> {
    return TaskStore.oneRef(await this.fetch("get_status_by_key", { key }));
  }

  /**
   * Tasks matching the filters, newest first — by id, which is time-ordered.
   * Page with `beforeId`: the id of the last task of one page is the cursor for
   * the next.
   */
  async list(input: ListInput = {}): Promise<Task[]> {
    // Validate up front, like submit's conflict guard: a typo'd status otherwise
    // matches nothing and returns [] indistinguishably from "no such tasks".
    if (input.status != null && !STATUSES.includes(input.status)) {
      throw new Error(`unknown status filter: ${input.status}`);
    }
    if ((input.limit != null && input.limit < 0) || (input.offset != null && input.offset < 0)) {
      throw new Error(`limit/offset must be >= 0, got limit=${input.limit} offset=${input.offset}`);
    }
    const rows = await this.fetch("list", {
      status: input.status ?? null,
      queue: input.queue ?? null,
      name: input.name ?? null,
      root_id: input.rootId ?? null,
      correlation_id: input.correlationId ?? null,
      before_id: input.beforeId ?? null,
      limit: input.limit ?? 100,
      offset: input.offset ?? 0,
    });
    return rows.map((r) => this.toTask(r));
  }

  /**
   * Cancel a task: a queued one ends `canceled` at once, a running one is
   * asked to stop. Resolves the task as the statement left it, or null if it
   * was already terminal or does not exist.
   *
   * `ifQueued` cancels only a task no worker has. A running task is then left
   * untouched and the call resolves null, so a non-null answer means the task
   * is `canceled` and no handler is running it — which is not "never ran": a
   * task waiting for a retry is queued too, with an attempt behind it. The
   * check and the cancel are one statement; reading the status first and
   * cancelling after leaves room for a claim in between.
   */
  async cancel(taskId: string, opts: CancelOptions = {}): Promise<Task | null> {
    return this.one(
      await this.fetch("cancel", { id: taskId, if_queued: opts.ifQueued ?? false }),
    );
  }

  async retry(taskId: string, opts: { resetAttempt?: boolean } = {}): Promise<Task | null> {
    return this.one(
      await this.fetch("retry", { id: taskId, reset_attempt: opts.resetAttempt ?? false }),
    );
  }

  async cancelByKey(key: string, opts: CancelOptions = {}): Promise<Task | null> {
    return this.byKey("cancel", key, { if_queued: opts.ifQueued ?? false });
  }

  async retryByKey(key: string, opts: { resetAttempt?: boolean } = {}): Promise<Task | null> {
    return this.byKey("retry", key, { reset_attempt: opts.resetAttempt ?? false });
  }

  /**
   * Resolve a key to the task it currently points at, then act on that task —
   * under the key's lock, so a concurrent `replace` can't repoint the key
   * between the lookup and the write (the transaction alone is not enough on
   * Postgres; see lock_key.sql).
   */
  private async byKey(name: string, key: string, params: Params): Promise<Task | null> {
    return this.tx(async (fetch) => {
      await fetch("lock_key", { key });
      const existing = (await fetch("get_key", { key })) as { task_id: string }[];
      if (!existing.length) return null;
      return this.one(await fetch(name, { id: existing[0].task_id, ...params }));
    });
  }

  /**
   * Delete terminal tasks that completed more than `olderThanMs` ago and return
   * their ids. Nothing else removes rows, so a long-lived database needs this
   * called periodically. Bounded by `limit` to keep each sweep a short write;
   * call it in a loop until it returns fewer than `limit`.
   *
   * `queue` / `status` / `name` narrow the sweep, which is what makes tiered
   * retention expressible at all — see PurgeInput.
   */
  async purge(input: PurgeInput = {}): Promise<string[]> {
    validatePurgeInput(input);
    const rows = await this.fetch("purge", {
      older_than_ms: input.olderThanMs ?? 0,
      queue: input.queue ?? null,
      status: input.status ?? null,
      name: input.name ?? null,
      limit: input.limit ?? 1_000,
    });
    return rows.map((r) => r.id as string);
  }

  /**
   * How many more tasks fit on `queue` under `maxDepth` — 0 once it is full.
   *
   * The cheap half of backpressure: bounded at `maxDepth` index entries, so it
   * stays cheap to ask on every enqueue. Use it directly to shed load or shape
   * a producer; `QueueDepthGate` builds the blocking form on top.
   */
  async queueDepth(queue: string, maxDepth: number): Promise<number> {
    if (!Number.isInteger(maxDepth) || maxDepth < 0) {
      throw new Error(`maxDepth must be a non-negative integer, got ${maxDepth}`);
    }
    const rows = await this.fetch("queue_depth", { queue, max_depth: maxDepth });
    return Number(rows[0]?.headroom ?? 0);
  }

  /**
   * Task counts grouped by queue, keyed by status and zero-filled —
   * `(await stats()).default.queued` is the backlog of a queue. A queue appears
   * only while it has rows; terminal tasks keep counting until `purge` removes
   * them.
   *
   * `queue` restricts the aggregate to one queue, which is also what stops the
   * caller paying for every other queue's rows: one installation carrying two
   * workloads is the coordination this project recommends, and the unfiltered
   * form reads the whole table. A named queue is always present in the result,
   * zero-filled if it has no rows at all — asking about a specific queue and
   * getting `undefined` back would make every caller write the same fallback.
   *
   * Filtered or not, this COUNTS, so it costs what it counts: a whole queue,
   * terminal rows included. Right for a dashboard, wrong on an interval — poll
   * `queueDepth`, which is bounded, and keep this for when the real numbers are
   * the point.
   */
  async stats(queue?: string): Promise<Record<string, Record<TaskStatus, number>>> {
    const zeros = (): Record<TaskStatus, number> =>
      Object.fromEntries(STATUSES.map((s) => [s, 0])) as Record<TaskStatus, number>;
    const out: Record<string, Record<TaskStatus, number>> = {};
    // Seed before the query, not after: a named queue with no rows returns no
    // rows to seed from, and that is exactly the case the promise is about.
    if (queue != null) out[queue] = zeros();
    for (const row of await this.fetch("stats", { queue: queue ?? null })) {
      const per = (out[row.queue] ??= zeros());
      per[row.status as TaskStatus] = Number(row.count);
    }
    return out;
  }

  /**
   * The workers running right now, as each last reported itself: the queues it
   * claims from and the task names it has handlers for. Oldest first.
   *
   * A worker is listed from its first report — made before its first claim —
   * until it stops, or for a few report intervals after it dies. One on an SDK
   * from before workers reported, or with reporting turned off, is never listed
   * though it runs tasks all the same: an empty answer means nobody *reports*.
   */
  async listWorkers(): Promise<WorkerInfo[]> {
    return (await this.fetch("list_workers", {})).map(rowToWorker);
  }

  /**
   * Report a worker as alive for the next `ttlMs`, with what it serves. The
   * worker's own beat calls this; see `Presence`.
   */
  async workerBeat(input: {
    workerId: string;
    queues: string[];
    names: string[];
    ttlMs: number;
  }): Promise<WorkerInfo> {
    const rows = await this.fetch("worker_beat", {
      worker_id: input.workerId,
      queues: input.queues,
      names: input.names,
      ttl_ms: input.ttlMs,
    });
    return rowToWorker(rows[0]);
  }

  /**
   * Remove every worker whose last report has lapsed — and `workerId` as well,
   * when given: a worker that is stopping, which should not linger until its
   * last report runs out. Returns the ids removed.
   */
  async workerGone(workerId?: string): Promise<string[]> {
    const rows = await this.fetch("worker_gone", { worker_id: workerId ?? null });
    return rows.map((row) => row.worker_id as string);
  }

  // ------------------------------------------------------------- worker side
  /**
   * Take up to `limit` claimable tasks. `names` restricts the claim to task names
   * this caller can actually run — a worker passes its registered handlers.
   * Queues alone do not partition work, so without it a worker claims a task it
   * cannot run and fails it permanently. Undefined means no filter; an empty
   * array claims nothing.
   */
  async claim(input: {
    queues: string[];
    workerId: string;
    leaseMs?: number;
    limit?: number;
    names?: string[];
  }): Promise<Task[]> {
    const names = input.names ?? null;
    const claimed = await this.claimSession(
      { queues: input.queues, workerId: input.workerId, leaseMs: input.leaseMs, names },
      (claim) => claim(names, input.limit ?? 1),
    );
    return claimed ?? [];
  }

  /**
   * Open one claim transaction and let the caller draw from it repeatedly.
   *
   * The transaction is what has to live here: the read-only probe that keeps an
   * idle worker off SQLite's single write lock, the `recover_leases` whose
   * reclaimed leases must be visible to the claims that follow and to nobody in
   * between, and the write lock itself. *What* gets claimed under it is the
   * caller's business — a worker drawing a separate quota per task name is
   * scheduling policy, and this layer has no vocabulary for the "handler call"
   * that policy is denominated in. It knows queues, names, limits and rows.
   *
   * `plan` is handed a `claim(names, limit)` it may call any number of times,
   * each a separate statement under the same lock and the same recovery, and
   * each free to size itself from what the previous one returned. That feedback
   * is the reason this is a callback rather than a list of quotas: a caller
   * dividing a budget up front has to guess, and every share handed to a name
   * with nothing queued is a slot left idle until the next poll.
   *
   * `plan` runs with the write lock held, so it must await nothing but that
   * callback and `heads`.
   *
   * `heads(names)` answers, for each of those names that has a due task, the
   * priority of the first row a draw for it would take — what a caller drawing
   * several names separately needs to decide which draw goes first. A name with
   * nothing due is absent from the reply.
   *
   * `names` is the union `plan` might ask for, and it filters the probe's
   * queued-work arm. Lease recovery is deliberately NOT filtered by it — nor is
   * the probe's expired-lease arm — because reclaiming a dead worker's task is
   * every worker's job, whatever names it happens to handle. Returns undefined
   * when the probe finds nothing claimable, in which case `plan` never runs and
   * no transaction is opened.
   */
  async claimSession<T>(
    input: { queues: string[]; workerId: string; leaseMs?: number; names: string[] | null },
    plan: (
      claim: (names: string[] | null, limit: number) => Promise<Task[]>,
      heads: (names: string[]) => Promise<Map<string, number>>,
    ) => Promise<T>,
  ): Promise<T | undefined> {
    // A list-valued filter cannot be read in claim order, so the planner sorts
    // every claimable row to take LIMIT of them and the claim's cost grows with
    // the backlog while it holds the transaction. Both filters therefore have an
    // equality form, picked per draw: one queue is the common deployment, and one
    // name is every per-name quota. See claim_one_queue.sql and claim_one_name.sql.
    const oneQueue = input.queues.length === 1;
    const base: Params = {
      queues: input.queues,
      queue: oneQueue ? input.queues[0] : null,
      names: input.names,
      name: null,
      worker_id: input.workerId,
      lease_ms: input.leaseMs ?? 30_000,
      limit: 1,
      lease_expired_error: LEASE_EXPIRED_ERROR_JSON,
      expired_error: EXPIRED_ERROR_JSON,
    };
    // Before the probe: a push-channel store has to know what this caller waits
    // on from its FIRST claim, not from its first empty poll.
    this.registerWakeable?.(input.queues);
    if (!(await this.hasClaimableWork(base))) return undefined;
    return this.tx(async (fetch) => {
      // Settle the queued tasks whose deadline has passed. The claims below
      // skip such rows on their own, so this is about telling whoever waits,
      // not about keeping the task from running.
      await fetch("expire_queued", base);
      await fetch("recover_leases", base);
      const heads = async (names: string[]): Promise<Map<string, number>> => {
        if (!names.length) return new Map();
        const rows = await fetch("claim_heads", { ...base, names });
        return new Map(rows.map((r) => [r.name as string, Number(r.priority)]));
      };
      const claim = async (names: string[] | null, limit: number): Promise<Task[]> => {
        // A draw asking for nothing, or filtered to no names, claims nothing —
        // answer it here rather than spending a statement to learn that.
        if (limit <= 0 || names?.length === 0) return [];
        const oneName = names?.length === 1;
        const statement = oneName
          ? oneQueue
            ? "claim_one_queue_one_name"
            : "claim_one_name"
          : oneQueue
            ? "claim_one_queue"
            : "claim";
        const rows = await fetch(statement, {
          ...base,
          names,
          name: oneName ? names![0] : null,
          limit,
        });
        return rows.map((r) => this.toTask(r));
      };
      return plan(claim, heads);
    });
  }

  async heartbeat(input: {
    taskId: string;
    workerId: string;
    attempt?: number;
    leaseMs?: number;
  }): Promise<Task> {
    return this.ownedWrite("heartbeat", input.taskId, {
      id: input.taskId,
      worker_id: input.workerId,
      attempt: input.attempt ?? null,
      lease_ms: input.leaseMs ?? 30_000,
    });
  }

  /**
   * Renew several leases in one statement. Returns `taskId -> cancel requested`
   * for the tasks this worker still holds.
   *
   * Deliberately not an ownedWrite: ownership is per task here, so there is no
   * single answer to "did it work". A task **absent** from the result lost its
   * lease, and the caller decides what that means for that one task rather than
   * failing the whole beat.
   *
   * It returns flags rather than Tasks because nothing downstream needs a task:
   * the caller renews leases and observes cancellation, and whole rows would drag
   * every payload back on every beat for the life of the call.
   */
  async heartbeatBatch(input: {
    taskIds: string[];
    workerId: string;
    /** The attempt each task is held on, parallel to `taskIds`. */
    attempts?: number[];
    leaseMs?: number;
  }): Promise<Map<string, boolean>> {
    if (!input.taskIds.length) return new Map();
    if (input.attempts && input.attempts.length !== input.taskIds.length) {
      throw new Error(
        `attempts must be parallel to taskIds: ${input.attempts.length} for ${input.taskIds.length}`,
      );
    }
    const rows = await this.fetch("heartbeat_batch", {
      ids: input.taskIds,
      worker_id: input.workerId,
      attempts: input.attempts ?? null,
      lease_ms: input.leaseMs ?? 30_000,
    });
    return new Map(rows.map((r) => [r.id as string, r.cancel_requested_at_ms != null]));
  }

  async progress(input: {
    taskId: string;
    workerId: string;
    attempt?: number;
    progress: number | null;
    message: string | null;
  }): Promise<Task> {
    return this.ownedWrite("progress", input.taskId, {
      id: input.taskId,
      worker_id: input.workerId,
      attempt: input.attempt ?? null,
      progress: input.progress,
      message: input.message,
    });
  }

  async succeed(input: {
    taskId: string;
    workerId: string;
    attempt?: number;
    result: unknown;
  }): Promise<Task> {
    return this.ownedWrite("succeed", input.taskId, {
      id: input.taskId,
      worker_id: input.workerId,
      attempt: input.attempt ?? null,
      result: input.result == null ? null : dumpJson(input.result),
      message: null,
    });
  }

  async complete(input: {
    taskId: string;
    workerId: string;
    attempt?: number;
    result: unknown;
  }): Promise<Task> {
    return this.ownedWrite("complete", input.taskId, {
      id: input.taskId,
      worker_id: input.workerId,
      attempt: input.attempt ?? null,
      result: input.result == null ? null : dumpJson(input.result),
    });
  }

  /**
   * Give a running task back unfinished: `queued` again, claimable at once, and
   * with the attempt its claim counted handed back — or `canceled`, if a cancel
   * was requested while it ran. What a worker does with a handler it has to
   * abandon at shutdown, so that an interrupted attempt is not charged as a
   * failed one. Ownership-checked like every other settlement — by attempt,
   * not by the lease's clock: a stopping worker whose heartbeat failed still
   * holds what nobody has recovered, and that is when giving it back matters.
   */
  async release(input: { taskId: string; workerId: string; attempt?: number }): Promise<Task> {
    return this.ownedWrite("release", input.taskId, {
      id: input.taskId,
      worker_id: input.workerId,
      attempt: input.attempt ?? null,
    });
  }

  /**
   * `complete`, with the caller's own writes committed in the same transaction.
   *
   * `fn` runs first and whatever it returns becomes the task's result; the
   * settlement is the last statement in the transaction. So a lost lease — the
   * settlement matching no row — rolls the caller's writes back with it, and
   * there is no ordering in which the work is recorded but the task is not.
   *
   * The settlement runs LAST rather than checking ownership up front on purpose:
   * the ownership predicate lives in the protocol's complete.sql, and a
   * fail-fast pre-check here would be a second copy of it, free to drift. The
   * cost of that choice is that a doomed attempt does its work before finding
   * out, which is the rare path.
   *
   * `fn` must be replayable for the same reason `tx`'s callback must be.
   */
  async completeIn<S, T>(
    input: { taskId: string; workerId: string; attempt?: number },
    fn: (session: S) => Promise<T>,
  ): Promise<{ task: Task; value: T }> {
    if (!this.txWithSession) {
      throw new UnsupportedBackend(
        "this store cannot share a transaction with the caller — " +
          "completeIn requires a Postgres store (see PgExecutor)",
      );
    }
    return this.txWithSession(async (fetch, session) => {
      const value = await fn(session as S);
      const rows = await fetch("complete", {
        id: input.taskId,
        worker_id: input.workerId,
        attempt: input.attempt ?? null,
        result: value == null ? null : dumpJson(value),
      });
      // Rolls back `fn`'s writes along with the settlement that did not land.
      if (!rows.length) throw new LostLease(input.taskId);
      return { task: this.toTask(rows[0]), value };
    });
  }

  async fail(input: {
    taskId: string;
    workerId: string;
    attempt?: number;
    error: unknown;
    retryable?: boolean;
    delayMs?: number;
  }): Promise<Task> {
    let error: string;
    try {
      error = dumpJson(input.error ?? {});
    } catch (err) {
      if (!(err instanceof SerializationError)) throw err;
      // A failure record must never itself fail to serialize (a TaskError
      // carrying exotic details would otherwise strand the task until lease
      // expiry). Strip the envelope to its string fields and record that.
      const e = (input.error ?? {}) as { type?: unknown; code?: unknown; message?: unknown };
      error = dumpJson(
        errorEnvelope({
          type: String(e.type ?? "TaskError"),
          code: String(e.code ?? "task_error"),
          message: String(e.message ?? ""),
          retryable: input.retryable !== false,
        }),
      );
    }
    return this.ownedWrite("fail", input.taskId, {
      id: input.taskId,
      worker_id: input.workerId,
      attempt: input.attempt ?? null,
      error,
      retryable: input.retryable !== false,
      delay_ms: input.delayMs ?? 0,
    });
  }
}
