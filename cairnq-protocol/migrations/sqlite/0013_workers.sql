-- Let a caller ask who is there to run a task: cairnq_workers.
--
-- A task that nobody claims looks the same whether no worker handles its name
-- or every worker that does is busy: it is `queued`, and stays so. The task
-- table cannot tell the two apart, because a worker leaves no trace in it until
-- it claims something. So each worker reports itself here: one row, written
-- when it starts and again every few seconds, naming the queues it claims from
-- and the task names it has handlers for.
--
-- A row is a claim to be alive until `alive_until_ms`, renewed by the next
-- beat. A worker that stops deletes its row; one that dies leaves it to lapse.
-- Readers count only unlapsed rows, and every beat deletes the lapsed ones, so
-- the table holds about one row per running worker and never needs a purge.
--
-- This is presence, not ownership. Nothing in the claim path reads it, a task's
-- lease is still what says who is running it, and a wrong or missing row costs
-- a diagnostic — never a task. A worker on an SDK from before this table, or
-- one with the beat turned off, runs tasks exactly as before and simply does
-- not appear.
--
-- `queues` and `names` are JSON arrays: SQLite has no array type, and the
-- claim statements already take both as JSON.
create table if not exists cairnq_workers (
    worker_id       text    primary key,
    queues          text    not null,
    names           text    not null,
    started_at_ms   integer not null,
    heartbeat_at_ms integer not null,
    alive_until_ms  integer not null
);

update cairnq_meta set value = '13' where key = 'schema_version';
