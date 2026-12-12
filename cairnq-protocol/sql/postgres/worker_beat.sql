-- A worker reports that it is alive: insert its row, or renew it.
--
-- Written when a worker starts and on a timer after that — never from the claim
-- path, which an idle worker runs without taking a write lock at all. The row
-- promises the worker is there until alive_until_ms; the next beat extends it.
--
-- `queues` and `names` are rewritten on every beat rather than once, so a
-- handler registered after the worker started shows up by the next one.
-- started_at_ms is set by the insert and left alone by the update.
--
-- Time comes from the DB clock, like a lease: workers on different machines
-- have no shared clock, and a reader compares against the same one.
-- params: worker_id, queues, names, ttl_ms
insert into cairnq_workers
    (worker_id, queues, names, started_at_ms, heartbeat_at_ms, alive_until_ms)
values (
    :worker_id,
    :queues::text[],
    :names::text[],
    (extract(epoch from now()) * 1000)::bigint,
    (extract(epoch from now()) * 1000)::bigint,
    (extract(epoch from now()) * 1000)::bigint + :ttl_ms
)
on conflict (worker_id) do update
set queues = excluded.queues,
    names = excluded.names,
    heartbeat_at_ms = excluded.heartbeat_at_ms,
    alive_until_ms = excluded.alive_until_ms
returning *;
