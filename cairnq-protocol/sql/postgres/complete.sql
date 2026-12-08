-- Finalize a task the worker finished running (Postgres dialect). Ownership-checked
-- like succeed. Atomic cancel-vs-success decision: if a cancel was requested while
-- the task ran, it finalizes as 'canceled' (the result is discarded — cancel wins);
-- otherwise 'succeeded' with the given result. Time comes from the DB clock.
-- Ownership is (running, worker_id, attempt) — see "Lease model" in PROTOCOL.md.
-- Not the lease's clock: a lease that ran out and that nobody has recovered is
-- still this attempt's, and :attempt is what tells this attempt from a later one
-- claimed under the same worker_id. A caller that passes no :attempt is checked
-- for (running, worker_id) alone.
-- params: id, worker_id, result (jsonb or null), attempt (optional)
update cairnq_tasks
set
    status = case when cancel_requested_at_ms is not null then 'canceled' else 'succeeded' end,
    result = case when cancel_requested_at_ms is not null then result else :result::jsonb end,
    progress = case when cancel_requested_at_ms is not null then progress else 1.0 end,
    -- Terminal on both branches, so unconditional: a lease describes an attempt in
    -- flight and this one just ended (see succeed.sql).
    lease_until_ms = null,
    completed_at_ms = (extract(epoch from now()) * 1000)::bigint,
    updated_at_ms = (extract(epoch from now()) * 1000)::bigint
where id = :id
  and status = 'running'
  and worker_id = :worker_id
  and (:attempt::int is null or attempt = :attempt)
returning *;
