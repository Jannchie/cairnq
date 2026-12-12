-- Manually re-enqueue a failed/canceled task (Postgres dialect). :reset_attempt
-- (native boolean) controls whether the attempt counter resets to 0. Time from
-- the DB clock.
-- params: id, reset_attempt (boolean)
update cairnq_tasks
set
    status = 'queued',
    error = null,
    worker_id = null,
    lease_until_ms = null,
    run_at_ms = (extract(epoch from now()) * 1000)::bigint,
    cancel_requested_at_ms = null,
    -- A deadline that has passed would fail the task again at the next sweep,
    -- and one that has not was set for a submit this is no longer. An explicit
    -- retry asks for the task to run.
    expires_at_ms = null,
    completed_at_ms = null,
    -- The previous attempt's progress bar dies with the attempt.
    progress = null,
    message = null,
    attempt = case when :reset_attempt then 0 else attempt end,
    updated_at_ms = (extract(epoch from now()) * 1000)::bigint
where id = :id and status in ('failed', 'canceled')
returning *;
