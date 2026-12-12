-- Extend the lease. Ownership-checked: 0 rows -> caller raises LostLease.
-- Returns the row (incl. cancel_requested_at_ms) so ctx.canceled() can ride on it.
-- Ownership is (running, worker_id, attempt) — see "Lease model" in PROTOCOL.md.
-- Not the lease's clock: a lease that ran out and that nobody has recovered is
-- still this attempt's, and :attempt is what tells this attempt from a later one
-- claimed under the same worker_id. A caller that passes no :attempt is checked
-- for (running, worker_id) alone.
-- params: id, worker_id, now_ms, lease_until_ms, attempt (optional)
update cairnq_tasks
set lease_until_ms = :lease_until_ms, updated_at_ms = :now_ms
where id = :id
  and status = 'running'
  and worker_id = :worker_id
  and (:attempt is null or attempt = :attempt)
returning *;
