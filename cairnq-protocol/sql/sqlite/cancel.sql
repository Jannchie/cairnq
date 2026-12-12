-- Cancel. queued -> canceled immediately; running -> set cancel_requested_at_ms
-- for cooperative exit (worker checks ctx.canceled()). Single statement covers
-- both. No-op (0 rows) for terminal tasks.
--
-- :if_queued (0/1) narrows it to the first half: cancel the task only if no
-- worker has it, and touch nothing otherwise (0 rows). Deciding that in this
-- one statement is the point — a caller that reads the status and then cancels
-- has a claim able to land in between, and ends up asking a task that just
-- started to stop.
-- params: id, now_ms, if_queued
update cairnq_tasks
set
    status = case when status = 'queued' then 'canceled' else status end,
    -- Asked twice, the time of the first request stands: the column says when
    -- cancellation was asked for, and a keyed submit that replaces a task
    -- already asked to stop asks again.
    cancel_requested_at_ms = case when status = 'running'
                                  then coalesce(cancel_requested_at_ms, :now_ms)
                                  else cancel_requested_at_ms end,
    completed_at_ms = case when status = 'queued' then :now_ms else completed_at_ms end,
    updated_at_ms = :now_ms
where id = :id
  and status in ('queued', 'running')
  and (not :if_queued or status = 'queued')
returning *;
