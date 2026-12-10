import { TaskTimeout } from "./errors.js";
import { nowMs } from "./ids.js";
import { isTerminal, type Task, type TaskRef } from "./models.js";
import type { DoneWatch, TaskStore } from "./store/base.js";

export const DEFAULT_WAIT_TIMEOUT_MS = 30_000;
export const DEFAULT_POLL_MS = 100;
export const MAX_POLL_MS = 500;
/**
 * The ceiling while the store is pushing the task's completion. The poll is
 * then only a guard against a push that never arrives — a listener connection
 * that died without saying so — and that is what this bounds: such a wait
 * notices up to this late, in exchange for a tenth of the reads.
 */
export const PUSHED_MAX_POLL_MS = 5_000;
const GROWTH = 1.5;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export interface PollOptions {
  timeoutMs: number;
  /** The first poll interval (default 100). */
  pollMs?: number;
  /** Ceiling the poll interval backs off to. Left out, it is 500 — or 5000
   * while a wait by id has the store pushing the task's completion (Postgres
   * with LISTEN up), where a poll only guards against a lost push. Given, it is
   * used as is, pushed or not: raise it for a task known to take minutes (fewer
   * reads), lower it when shaving the average half-interval of
   * completion-detection latency matters. */
  maxPollMs?: number;
}

/**
 * Grow the polling interval towards the ceiling.
 *
 * wait() has no idea whether the task takes 50ms or an hour. Starting tight keeps
 * short tasks snappy; growing keeps a long wait from costing a read every 100ms
 * for its whole duration. The +1 keeps truncation from pinning tiny intervals:
 * Math.floor(1 * 1.5) === 1 would otherwise never grow past 1.
 */
export function nextPollMs(current: number, maxMs: number): number {
  return Math.min(maxMs, Math.max(current + 1, Math.floor(current * GROWTH)));
}

/**
 * Poll `probe` until it reports a terminal status, then return the full task
 * via `read`; or throw once the timeout elapses.
 *
 * The loop's repeated read is the status-only `probe` (see get_status.sql): a
 * waiting caller asks nothing but "is it finished yet", and re-reading the whole
 * row would drag the payload back — and re-parse it — on every beat for the life
 * of the wait. The full row is read once, when the probe turns terminal or, on
 * the timeout beat, for the error's snapshot. Between the probe and that read
 * the row can vanish (purge) or the key repoint (`replace`); a read that comes
 * back empty or non-terminal is simply not finished, and the loop keeps polling.
 *
 * `wake` is what the loop sleeps on between reads: a store with a push channel
 * (Postgres) cuts it short when the task goes terminal, but the re-probe is the
 * source of truth either way, so a plain sleep is always a correct answer.
 *
 * What `wake` must not do is start listening only once it is called. The probe
 * is a round trip, and a task that finishes during it has already sent its one
 * notification by the time the loop gets round to waiting — so both callers
 * hand in a wake backed by a watch opened *before* the probe it follows (see
 * TaskStore.taskDoneWatch).
 *
 * `pushed` says whether that push is live right now. While it is, and the
 * caller named no ceiling, the interval keeps growing past the usual one. Two
 * schedules run side by side rather than one interval being stretched and
 * clamped: a nap taken without the push is then exactly the nap this loop would
 * have taken had the push never existed. And a nap is only a pushed one when
 * the push was live before the probe as well as after it — a listener that came
 * up mid-read may have missed the completion the read did not see either.
 */
async function poll(
  probe: () => Promise<TaskRef | null>,
  read: () => Promise<Task | null>,
  wake: (ref: TaskRef | null, ms: number) => Promise<void>,
  pushed: () => boolean,
  subject: string,
  key: string | null,
  { timeoutMs, pollMs = DEFAULT_POLL_MS, maxPollMs }: PollOptions,
): Promise<Task> {
  const deadline = nowMs() + timeoutMs;
  let interval = pollMs;
  let pushedInterval = pollMs;
  for (;;) {
    const covered = pushed();
    const ref = await probe();
    const remaining = deadline - nowMs();
    // The one full-read site: when the probe says finished, or on the timeout
    // beat for the error's stuck-in-what-state snapshot. No ref means no row,
    // so there is nothing for a read to add to either case.
    const task = ref && (isTerminal(ref) || remaining <= 0) ? await read() : null;
    if (task && isTerminal(task)) return task;
    if (remaining <= 0) throw new TaskTimeout(ref?.id ?? subject, { timeoutMs, task, key });
    await wake(ref, Math.min(covered && pushed() ? pushedInterval : interval, remaining));
    interval = nextPollMs(interval, maxPollMs ?? MAX_POLL_MS);
    pushedInterval = nextPollMs(pushedInterval, maxPollMs ?? PUSHED_MAX_POLL_MS);
  }
}

/** Poll the task's status until terminal or timeout. Returns the terminal Task
 * (any status). Throws TaskTimeout, leaving the task running. `pollMs` is the
 * *first* interval; it backs off towards `maxPollMs`. */
export async function pollWait(
  store: TaskStore,
  taskId: string,
  opts: PollOptions,
): Promise<Task> {
  const watch = store.taskDoneWatch(taskId);
  try {
    return await poll(
      () => store.getStatus(taskId),
      () => store.get(taskId),
      (_ref, ms) => watch.wait(ms),
      () => watch.live === true,
      taskId,
      null,
      opts,
    );
  } finally {
    watch.close();
  }
}

/**
 * The same wait, following a key instead of an id.
 *
 * The key is re-resolved on every probe, because that is what a key means: a
 * pointer to the task that is *current* under it. A `replace` landing mid-wait
 * moves the wait onto the new task rather than reporting the cancellation of the
 * old one, and a key that points at nothing yet is simply not finished — it
 * polls until something appears, the same way waiting on an id that does not
 * exist yet does.
 *
 * There is nothing to subscribe to before the key resolves, so those naps are
 * plain sleeps. Once it resolves the task is watched like any other — but the
 * id only became known from a probe, so that probe ran unwatched: the first
 * wake after the key resolves (or repoints) opens the watch and returns at once,
 * and the re-probe that follows is the one taken with the watch in place.
 *
 * The push never relaxes this wait's ceiling. It announces a task finishing,
 * not a key being repointed: after a `replace` of a running task the key
 * already names the new task while the old one, the one being watched, is still
 * winding down. Only the poll finds that out.
 */
export async function pollWaitByKey(
  store: TaskStore,
  key: string,
  opts: PollOptions,
): Promise<Task> {
  let watched: { id: string; watch: DoneWatch } | null = null;
  const wake = async (ref: TaskRef | null, ms: number): Promise<void> => {
    if (watched && watched.id !== ref?.id) {
      watched.watch.close();
      watched = null;
    }
    if (!ref) return sleep(ms);
    if (!watched) {
      watched = { id: ref.id, watch: store.taskDoneWatch(ref.id) };
      return;
    }
    return watched.watch.wait(ms);
  };
  try {
    return await poll(
      () => store.getStatusByKey(key),
      () => store.getByKey(key),
      wake,
      () => false,
      key,
      key,
      opts,
    );
  } finally {
    (watched as { watch: DoneWatch } | null)?.watch.close();
  }
}
