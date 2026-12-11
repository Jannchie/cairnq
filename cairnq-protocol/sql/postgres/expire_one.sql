-- Fail ONE queued task whose deadline has passed (Postgres dialect). The keyed submit's
-- half of expire_queued: it has found its key on a queued task with a deadline
-- and must know, before its strategy reads the task, whether that task is
-- still one a worker could run.
--
-- By id, not the sweep: a submit has no business settling every other overdue
-- task on the way, and — the reason it is a statement of its own — the sweep
-- skips rows another transaction holds, which is right for a worker (the next
-- poll comes back for them) and wrong here. A row a worker's sweep is failing
-- at this moment would be skipped, read back as still queued, and reused: the
-- caller handed a task that is expired the instant that worker commits. This
-- waits for the row instead and decides on what it then is.
--
-- Same outcome as expire_queued: terminal `failed` with the `expired` envelope.
-- params: id, expired_error (JSON envelope text)
update cairnq_tasks
set
    status = 'failed',
    error = :expired_error::jsonb,
    completed_at_ms = (extract(epoch from clock_timestamp()) * 1000)::bigint,
    updated_at_ms = (extract(epoch from clock_timestamp()) * 1000)::bigint
where id = :id
  and status = 'queued'
  and expires_at_ms is not null
  and expires_at_ms <= (extract(epoch from clock_timestamp()) * 1000)::bigint
returning *;
