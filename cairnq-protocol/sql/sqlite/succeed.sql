-- Mark succeeded. Ownership-checked. worker_id kept for audit.
-- Ownership is (running, worker_id, attempt) — see "Lease model" in PROTOCOL.md.
-- Not the lease's clock: a lease that ran out and that nobody has recovered is
-- still this attempt's, and :attempt is what tells this attempt from a later one
-- claimed under the same worker_id. A caller that passes no :attempt is checked
-- for (running, worker_id) alone.
-- params: id, worker_id, now_ms, result (JSON text), message, attempt (optional)
update cairnq_tasks
set
    status = 'succeeded',
    result = :result,
    progress = 1.0,
    message = coalesce(:message, message),
    -- A lease describes an attempt in flight; this one just ended. worker_id is
    -- what carries the audit trail (who ran it), so nothing is lost by clearing
    -- it, and the terminal-lease invariant holds — see PROTOCOL.md §Lease model.
    lease_until_ms = null,
    completed_at_ms = :now_ms,
    updated_at_ms = :now_ms
where id = :id
  and status = 'running'
  and worker_id = :worker_id
  and (:attempt is null or attempt = :attempt)
returning *;
