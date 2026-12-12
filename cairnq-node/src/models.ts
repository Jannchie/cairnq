// STATUSES is the canonical declaration within the TS SDK; TaskStatus derives from
// it so the type and the runtime set can't drift apart. The cross-language source of
// truth is the status CHECK constraint in cairnq-protocol's migration, which the
// conformance suite pins this set against.
export const STATUSES = ["queued", "running", "succeeded", "failed", "canceled"] as const;
export type TaskStatus = (typeof STATUSES)[number];

/**
 * The JSON error envelope (see PROTOCOL.md): what a failed attempt records in
 * `error`, whoever recorded it — a thrown error, a `TaskError`, `ctx.fail`, a
 * missing handler, an expired lease. `code` is the field to branch on.
 *
 * A type alias rather than an interface so it stays assignable to
 * `Record<string, unknown>`, which is how code written against the untyped
 * `error` tends to pass it on.
 */
export type ErrorEnvelope = {
  type: string;
  code: string;
  message: string;
  retryable: boolean;
  details: Record<string, unknown>;
};

/** Every column of a task but the three whose type follows from its status. */
interface TaskColumns<P> {
  id: string;
  name: string;
  queue: string;
  payload: P;
  metadata: any;
  progress: number | null;
  message: string | null;
  attempt: number;
  max_attempts: number;
  priority: number;
  worker_id: string | null;
  lease_until_ms: number | null;
  run_at_ms: number;
  /** The deadline for being started (`expiresInMs` at submit), or null. A
   * queued task past it is never claimed and ends `failed` with code
   * `expired`; a running one is unaffected. */
  expires_at_ms: number | null;
  cancel_requested_at_ms: number | null;
  parent_id: string | null;
  root_id: string | null;
  correlation_id: string | null;
  created_at_ms: number;
  updated_at_ms: number;
  completed_at_ms: number | null;
}

/**
 * What `status`, `result` and `error` can be together — the part of a task that
 * a check on `status` narrows.
 *
 * A result exists on a succeeded task and nowhere else: nothing but success
 * writes one, and a succeeded task cannot be retried. A failed task always
 * carries the envelope of the failure that ended it. Elsewhere `error` is
 * whatever the last attempt that failed left behind, if any did — a task that
 * succeeded on its second attempt still shows why the first one failed.
 */
type TaskOutcome<R> =
  | { status: "succeeded"; result: R; error: ErrorEnvelope | null }
  | { status: "failed"; result: null; error: ErrorEnvelope }
  | { status: "queued" | "running" | "canceled"; result: null; error: ErrorEnvelope | null };

/**
 * A task row. `P` and `R` are its payload and result types: both default to
 * `any`, so an untyped `Task` reads as it always did, and `submit(def, ...)` /
 * `wait(task)` fill them in from a `TaskDef<P, R>`.
 *
 * A union over `status`, so the check a caller already writes is the one that
 * types the rest: inside `if (task.status === "succeeded")`, `task.result` is
 * `R`; inside `if (task.status === "failed")`, `task.error` is an
 * `ErrorEnvelope`. That makes `submit` + `wait` the non-throwing counterpart of
 * `call`, with no cast on either branch.
 */
export type Task<P = any, R = any> = TaskColumns<P> & TaskOutcome<R>;

/** The id + status pair the wait loop polls on (see get_status.sql) — a probe,
 * not a snapshot: everything else about the task is deliberately not read. */
export interface TaskRef {
  id: string;
  status: TaskStatus;
}

export const JSON_COLUMNS = ["payload", "result", "error", "metadata"] as const;
// The bigint columns. `attempt` / `max_attempts` / `priority` are int4 and
// `progress` is double precision, so every driver already gives those as numbers;
// only int8 has a wire form worth normalizing. Nullability differs per column
// (completed_at_ms may be null, created_at_ms may not), so the coercion has to
// preserve null rather than turn it into 0.
export const MS_COLUMNS = [
  "lease_until_ms",
  "run_at_ms",
  "expires_at_ms",
  "cancel_requested_at_ms",
  "created_at_ms",
  "updated_at_ms",
  "completed_at_ms",
] as const;
// As a const tuple so TerminalStatus derives from it — the same declare-once
// pattern as STATUSES/TaskStatus above.
export const TERMINAL = ["succeeded", "failed", "canceled"] as const;
export type TerminalStatus = (typeof TERMINAL)[number];

export function isTerminalStatus(status: TaskStatus): status is TerminalStatus {
  return (TERMINAL as readonly TaskStatus[]).includes(status);
}

/** Map a probe row (see get_status.sql) to a TaskRef — the ref twin of
 * rowToTask, so the row shape stays models' knowledge alone. */
export function rowToRef(row: Record<string, unknown>): TaskRef {
  return { id: row.id as string, status: row.status as TaskStatus };
}

/**
 * Map a row to a Task.
 *
 * `jsonIsText` says how this driver delivers a JSON column, and it has to be
 * told rather than inferred. SQLite (TEXT) hands back the JSON text to parse; a
 * jsonb-aware driver (`pg`) hands back an already-decoded value. Those two are
 * distinguishable for an object or an array — but not for a JSON *string*, where
 * the text form (`"hello"`, quotes included) and the decoded form (`hello`) are
 * both, simply, strings. Guessing from the value used to double-parse the
 * decoded one: `"s3://…"` threw a SyntaxError, and `"42"` came back as the
 * NUMBER 42 — silent corruption for any payload or result that is a top-level
 * string. The store knows which driver it has; models does not, so it asks.
 */
export function rowToTask(row: Record<string, unknown>, jsonIsText: boolean): Task {
  const t: Record<string, unknown> = { ...row };
  for (const col of JSON_COLUMNS) {
    const v = row[col];
    // A SQL NULL and a decoded JSON `null` both arrive as null and both mean
    // "no value"; only a real text form is parsed.
    t[col] = v == null ? null : jsonIsText ? JSON.parse(v as string) : v;
  }
  for (const col of MS_COLUMNS) {
    const v = row[col];
    // Same argument, for the other column type the drivers disagree about.
    // Postgres sends int8 down the wire as text to protect precision it cannot
    // know is unneeded; `pg` surfaces that as a string, postgres.js does too,
    // asyncpg decodes to int. Normalizing here rather than demanding it of every
    // driver is what keeps an INJECTED executor honest: the alternative is
    // asking an application to change its driver's global int8 handling to suit
    // cairnq, which breaks that application's own bigint columns.
    //
    // Lossless: every one of these is an epoch-ms, and a millisecond timestamp
    // does not reach Number.MAX_SAFE_INTEGER until the year 287396.
    t[col] = v == null ? null : Number(v);
  }
  return t as unknown as Task;
}

/** Accepts anything carrying a status — a Task or a TaskRef probe. */
export function isTerminal(task: Pick<Task, "status">): boolean {
  return isTerminalStatus(task.status);
}

export function cancelRequested(task: Task): boolean {
  return task.cancel_requested_at_ms != null;
}

// Status predicates — mirror the Python `task.succeeded` properties so callers
// don't compare status strings by hand.
export const isQueued = (task: Task): boolean => task.status === "queued";
export const isRunning = (task: Task): boolean => task.status === "running";
export const isSucceeded = <P, R>(
  task: Task<P, R>,
): task is Extract<Task<P, R>, { status: "succeeded" }> => task.status === "succeeded";
export const isFailed = <P, R>(
  task: Task<P, R>,
): task is Extract<Task<P, R>, { status: "failed" }> => task.status === "failed";
export const isCanceled = (task: Task): boolean => task.status === "canceled";
