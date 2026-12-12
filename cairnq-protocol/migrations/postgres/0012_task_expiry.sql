-- Give a task a deadline for being STARTED: expires_at_ms.
--
-- Until now the only way to say "this work is worthless unless a worker picks
-- it up soon" was to do it from outside: wait a while, read the status, and
-- cancel if it still said queued. That is two statements with a claim able to
-- land between them, so the caller either cancelled work a worker had just
-- started or, having seen it start, could not tell — and a caller that simply
-- gave up left the task queued, to be run later for nobody.
--
-- The column is null for a task with no deadline, which is every task an older
-- SDK submits and every task submitted without `expires_in_ms`. A queued row
-- whose deadline has passed is never claimed (every claim statement filters on
-- it) and is turned terminal by expire_queued.sql, which runs in the claim
-- transaction next to recover_leases. A RUNNING task is not affected: the
-- deadline bounds the wait for a worker, not the work — that is `max_run_ms`.
--
-- The index is partial on exactly the rows the sweep and the probe look for, so
-- it holds nothing for an installation that never sets a deadline, and a
-- deadline's entry leaves it the moment the task is claimed or settles.
--
-- An older SDK sharing the database keeps working — it never names the column —
-- but it does not ENFORCE it either: its claim statements carry no such filter.
-- Nor does its `retry` clear it: a task with a deadline that an older SDK
-- retries by hand is still overdue, and the next worker that knows the column
-- expires it again. Upgrade every worker, and every process that retries,
-- before relying on a deadline.
--
-- ADD COLUMN with no default is a catalog change on Postgres: no table rewrite,
-- and the lock is held only for that. The index build does read the table, but
-- matches no rows yet.
alter table cairnq_tasks add column if not exists expires_at_ms bigint;

create index if not exists cairnq_tasks_expiry_idx
    on cairnq_tasks (expires_at_ms)
    where status = 'queued' and expires_at_ms is not null;

update cairnq_meta set value = '12' where key = 'schema_version';
