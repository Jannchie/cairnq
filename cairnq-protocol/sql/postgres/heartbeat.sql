-- Extend the lease (Postgres dialect). Ownership-checked: 0 rows -> caller raises
-- LostLease. Returns the row (incl. cancel_requested_at_ms) so ctx.canceled() can
-- ride on it. New lease (now + :lease_ms) and time come from the DB clock.
-- Ownership is (running, worker_id, attempt) — see "Lease model" in PROTOCOL.md.
-- Not the lease's clock: a lease that ran out and that nobody has recovered is
-- still this attempt's, and :attempt is what tells this attempt from a later one
-- claimed under the same worker_id. A caller that passes no :attempt is checked
-- for (running, worker_id) alone.
-- params: id, worker_id, lease_ms, attempt (optional)
update cairnq_tasks
set lease_until_ms = (extract(epoch from now()) * 1000)::bigint + :lease_ms,
    updated_at_ms = (extract(epoch from now()) * 1000)::bigint
where id = :id
  and status = 'running'
  and worker_id = :worker_id
  and (:attempt::int is null or attempt = :attempt)
returning *;
