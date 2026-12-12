-- Give a running task back, unfinished and unpenalized (Postgres dialect). Ownership-checked.
--
-- For a worker that is shutting down with the handler still running: the attempt
-- did not fail, it was interrupted, so it must not count. The alternative is to
-- leave the row `running` until its lease expires, which redelivers late and
-- spends an attempt on the way — and a task submitted with `max_attempts = 1`
-- then ends `failed` for no reason but a deploy.
--
-- Two outcomes, decided in one statement like fail.sql:
--   1. a cancel was requested while it ran -> terminal 'canceled'. Cancel wins on
--      every path out of `running`, this one included.
--   2. otherwise -> 'queued', claimable at once, with the attempt the claim
--      counted handed back (`attempt - 1`).
-- `run_at_ms` is left alone too, and that is the point of it: the task was due
-- before it was claimed, so it is due now, and keeping the value puts it back
-- where it stood in the queue. Recovery from an expired lease does the opposite
-- (re-stamps it, to the back) because a task whose worker died may be what
-- killed it; a task interrupted by a deploy did nothing to earn the back of a
-- backlog, and a long one would otherwise restart behind everything submitted
-- since it began.
-- `error` is left alone: it still describes the last attempt that actually ended.
-- progress/message describe the attempt being abandoned, so the requeue clears
-- them, as every other requeue does.
-- Time from the DB clock. The transition to `queued` fires cairnq_queued
-- (migration 0003), so another worker picks the task up without waiting a poll.
-- Ownership is (running, worker_id, attempt), as in fail.sql — not the lease's
-- clock. A lease that ran out with nobody having recovered it is still this
-- attempt's, and a stopping worker whose heartbeat failed is exactly the one
-- that needs to give the task back rather than leave it to recovery. A caller
-- that passes no :attempt is checked for (running, worker_id) alone.
-- params: id, worker_id, attempt (optional)
update cairnq_tasks
set
    status = case when cancel_requested_at_ms is not null then 'canceled' else 'queued' end,
    worker_id = case when cancel_requested_at_ms is null then null else worker_id end,
    lease_until_ms = null,
    attempt = case when cancel_requested_at_ms is null then attempt - 1 else attempt end,
    completed_at_ms = case when cancel_requested_at_ms is null
                           then null else (extract(epoch from now()) * 1000)::bigint end,
    progress = case when cancel_requested_at_ms is null then null else progress end,
    message = case when cancel_requested_at_ms is null then null else message end,
    updated_at_ms = (extract(epoch from now()) * 1000)::bigint
where id = :id
  and status = 'running'
  and worker_id = :worker_id
  and (:attempt::int is null or attempt = :attempt)
returning *;
