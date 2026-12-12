-- Fail the queued tasks whose deadline has passed. Run inside the claim
-- transaction, before the claims. Nothing depends on it having run: every claim
-- statement skips an overdue task by itself, and one this pass misses —
-- recover_leases requeueing a task already past its deadline, say — is settled
-- by the next.
--
-- The outcome is terminal `failed` with an `expired` envelope, never `canceled`:
-- nobody asked for this task to stop, it simply was not started in time, and a
-- caller needs to tell the two apart. The envelope replaces whatever a previous
-- attempt recorded, as lease expiry's does.
--
-- Like recover_leases it is not filtered by queue or name: settling an expired
-- task is every worker's job, including one that could never have run it. The
-- scan is cairnq_tasks_expiry_idx (0012), which holds only queued rows that
-- have a deadline.
-- params: now_ms, expired_error (JSON envelope text)
update cairnq_tasks
set
    status = 'failed',
    error = :expired_error,
    completed_at_ms = :now_ms,
    updated_at_ms = :now_ms
where status = 'queued'
  and expires_at_ms is not null
  and expires_at_ms <= :now_ms
returning *;
