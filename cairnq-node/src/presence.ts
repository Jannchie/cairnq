import { TaskTimeout } from "./errors.js";
import { isQueued } from "./models.js";
import type { TaskStore } from "./store/base.js";

/**
 * Worker presence: who is there to run a task.
 *
 * A task nobody claims looks the same whether no worker handles its name or
 * every worker that does is busy — `queued`, and staying so. A worker leaves no
 * trace in the task table until it claims something, so each one reports itself
 * in `cairnq_workers` instead (see 0013_workers.sql): a row written when it
 * starts and renewed on a timer, removed when it stops, and left to lapse when
 * it dies.
 *
 * Presence is not ownership. Nothing in the claim path reads it, and a wrong or
 * missing row costs a diagnostic, never a task.
 */

/** One running worker, as it last reported itself. */
export interface WorkerInfo {
  worker_id: string;
  /** The queues it claims from. */
  queues: string[];
  /** The task names it has handlers for. */
  names: string[];
  started_at_ms: number;
  /** Its last report. */
  heartbeat_at_ms: number;
  /** Until when that report stands; past it the worker counts as gone. */
  alive_until_ms: number;
}

/** How often a worker reports itself unless told otherwise. */
export const DEFAULT_PRESENCE_INTERVAL_MS = 15_000;
/**
 * A report stands for this many intervals. Three, so a worker has to miss two
 * beats in a row — a long GC pause, a slow write behind a busy database — before
 * it reads as gone while it is still running.
 */
export const PRESENCE_TTL_BEATS = 3;

const array = (v: unknown): string[] => (typeof v === "string" ? JSON.parse(v) : v) as string[];

/** SQLite stores the two lists as JSON text and Postgres as text[]; int8 comes
 * back as text from most Postgres drivers (see rowToTask). */
export function rowToWorker(row: Record<string, unknown>): WorkerInfo {
  return {
    worker_id: row.worker_id as string,
    queues: array(row.queues),
    names: array(row.names),
    started_at_ms: Number(row.started_at_ms),
    heartbeat_at_ms: Number(row.heartbeat_at_ms),
    alive_until_ms: Number(row.alive_until_ms),
  };
}

/** Whether a worker would claim a task of this name — from this queue, when one
 * is given. */
export function serves(worker: WorkerInfo, name: string, queue?: string): boolean {
  return worker.names.includes(name) && (queue == null || worker.queues.includes(queue));
}

/**
 * The beat that keeps one worker's row alive for as long as it runs.
 *
 * On its own timer rather than in the claim path: an idle worker polls without
 * taking a write lock at all, and a report every poll would hand that back.
 */
export class Presence {
  private timer: ReturnType<typeof setTimeout> | null = null;
  private beating: Promise<void> = Promise.resolve();
  private stopped = false;

  constructor(
    private readonly store: TaskStore,
    private readonly intervalMs: number,
    /** Read on every beat, so a handler registered later is reported too. */
    private readonly describe: () => { workerId: string; queues: string[]; names: string[] },
    private readonly report: (err: unknown) => void,
  ) {}

  /** Report now, then on every interval. Resolves once the first report is in,
   * so a worker that has started claiming is already visible. */
  async start(): Promise<void> {
    await this.beat();
    this.schedule();
  }

  /** Stop reporting and take the row away, so a worker that stopped cleanly is
   * gone at once instead of when its last report lapses. */
  async stop(): Promise<void> {
    this.stopped = true;
    if (this.timer) clearTimeout(this.timer);
    await this.beating;
    try {
      await this.store.workerGone(this.describe().workerId);
    } catch (err) {
      this.report(err);
    }
  }

  private schedule(): void {
    if (this.stopped) return;
    this.timer = setTimeout(() => {
      this.beating = this.beat().then(() => this.schedule());
    }, this.intervalMs);
    // The run loop is what keeps a worker's process alive, not its reports.
    this.timer.unref?.();
  }

  /** Never rejects: a report that failed is retried by the next one, and the
   * worker's tasks do not depend on it. */
  private async beat(): Promise<void> {
    try {
      await this.store.workerBeat({
        ...this.describe(),
        ttlMs: this.intervalMs * PRESENCE_TTL_BEATS,
      });
      // Lapsed rows have no owner left to remove them; whoever is alive sweeps.
      await this.store.workerGone();
    } catch (err) {
      this.report(err);
    }
  }
}

/** Start a worker's beat — or do nothing, for an interval of 0. */
export async function startPresence(
  store: TaskStore,
  intervalMs: number = DEFAULT_PRESENCE_INTERVAL_MS,
  describe: () => { workerId: string; queues: string[]; names: string[] },
  report: (err: unknown) => void,
): Promise<Presence | null> {
  if (intervalMs === 0) return null;
  const presence = new Presence(store, intervalMs, describe, report);
  await presence.start();
  return presence;
}

/**
 * Say who was there to run a task that timed out still queued, then rethrow.
 *
 * One read, on the timeout path only. A lookup that fails leaves the timeout as
 * it was: the caller is owed the TaskTimeout, not whatever went wrong while
 * explaining it.
 */
export async function explainTimeout(store: TaskStore, err: unknown): Promise<never> {
  if (err instanceof TaskTimeout && err.task && isQueued(err.task)) {
    const { name, queue } = err.task;
    try {
      const workers = await store.listWorkers();
      err.explain(workers.filter((w) => serves(w, name, queue)).length);
    } catch {
      // The timeout stands unexplained.
    }
  }
  throw err;
}
