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
-- `error` is left alone: it still describes the last attempt that actually ended.
-- progress/message describe the attempt being abandoned, so the requeue clears
-- them, as every other requeue does.
-- Time from the DB clock. The transition to `queued` fires cairnq_queued
-- (migration 0003), so another worker picks the task up without waiting a poll.
-- params: id, worker_id
update cairnq_tasks
set
    status = case when cancel_requested_at_ms is not null then 'canceled' else 'queued' end,
    worker_id = case when cancel_requested_at_ms is null then null else worker_id end,
    lease_until_ms = null,
    attempt = case when cancel_requested_at_ms is null then attempt - 1 else attempt end,
    run_at_ms = case when cancel_requested_at_ms is null
                     then (extract(epoch from now()) * 1000)::bigint else run_at_ms end,
    completed_at_ms = case when cancel_requested_at_ms is null
                           then null else (extract(epoch from now()) * 1000)::bigint end,
    progress = case when cancel_requested_at_ms is null then null else progress end,
    message = case when cancel_requested_at_ms is null then null else message end,
    updated_at_ms = (extract(epoch from now()) * 1000)::bigint
where id = :id
  and status = 'running'
  and worker_id = :worker_id
  and lease_until_ms > (extract(epoch from now()) * 1000)::bigint
returning *;
