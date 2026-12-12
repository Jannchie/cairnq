-- Update progress/message (Postgres dialect). Ownership-checked. Does not change
-- status. Both fields are coalesced, symmetrically: progress(value) keeps the
-- prior message, progress(null, message) keeps the prior fraction. Passing null
-- means "leave this alone", never "clear it". Time comes from the DB clock.
-- Ownership is (running, worker_id, attempt) — see "Lease model" in PROTOCOL.md.
-- Not the lease's clock: a lease that ran out and that nobody has recovered is
-- still this attempt's, and :attempt is what tells this attempt from a later one
-- claimed under the same worker_id. A caller that passes no :attempt is checked
-- for (running, worker_id) alone.
-- params: id, worker_id, progress, message, attempt (optional)
update cairnq_tasks
set progress = coalesce(:progress, progress),
    message = coalesce(:message, message),
    updated_at_ms = (extract(epoch from now()) * 1000)::bigint
where id = :id
  and status = 'running'
  and worker_id = :worker_id
  and (:attempt::int is null or attempt = :attempt)
returning *;
