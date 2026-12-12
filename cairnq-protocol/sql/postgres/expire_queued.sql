-- Fail the queued tasks whose deadline has passed (Postgres dialect). Run inside
-- the claim transaction, before the claims, so they do not have to walk over
-- rows that are only waiting to be swept. Nothing depends on it having run:
-- every claim statement skips an overdue task by itself, and one this pass
-- misses — recover_leases requeueing a task already past its deadline, say — is
-- settled by the next.
--
-- The outcome is terminal `failed` with an `expired` envelope, never `canceled`:
-- nobody asked for this task to stop, it simply was not started in time, and a
-- caller needs to tell the two apart. The envelope replaces whatever a previous
-- attempt recorded, as lease expiry's does.
--
-- Like recover_leases it is not filtered by queue or name — settling an expired
-- task is every worker's job, including one that could never have run it — and
-- it takes FOR UPDATE SKIP LOCKED for the same reason: a row some other
-- transaction is expiring or cancelling right now is skipped and that outcome
-- stands. The status transition fires cairnq_done (migration 0003), so a waiter
-- learns of it without polling.
--
-- Time is clock_timestamp() in a scalar subselect; see recover_leases.sql for
-- why both halves of that matter. The scan is cairnq_tasks_expiry_idx (0012),
-- which holds only queued rows that have a deadline.
-- params: expired_error (jsonb envelope)
update cairnq_tasks
set
    status = 'failed',
    error = :expired_error::jsonb,
    completed_at_ms = (extract(epoch from clock_timestamp()) * 1000)::bigint,
    updated_at_ms = (extract(epoch from clock_timestamp()) * 1000)::bigint
where id in (
    select id from cairnq_tasks
    where status = 'queued'
      and expires_at_ms is not null
      and expires_at_ms <= (select (extract(epoch from clock_timestamp()) * 1000)::bigint)
    for update skip locked
)
returning *;
