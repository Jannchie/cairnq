-- get_status.sql, following a key instead of an id (Postgres dialect) — the
-- probe behind wait_by_key. Resolves the key on every read, so a `replace`
-- landing mid-wait moves the wait onto the new task.
--
-- cancel_requested_at_ms rides along for submit's depth gate, which has to
-- tell a running task from one that is already lost (see PROTOCOL.md "Key
-- conflict"); the wait loop does not read it.
-- params: key
select t.id, t.status, t.cancel_requested_at_ms from cairnq_tasks t
join cairnq_task_keys k on k.task_id = t.id
where k.key = :key;
