-- The workers alive right now: every row whose promise has not lapsed.
-- Read-only.
--
-- Liveness is decided here, against the clock the rows were written with, not
-- by whether a lapsed row has been swept yet — a reader must not see a worker
-- that died just because nobody has beaten since.
--
-- Unfiltered on purpose. The table holds one row per running worker, so there
-- is nothing for an index to save, and "is anyone handling this name on this
-- queue" is answered by the SDK from these rows.
--
-- Read-only, and it must stay that way: isWriteStatement/_is_write_statement
-- route a non-select into the group commit, which would put this read behind
-- SQLite's write lock.
-- params: now_ms
select worker_id, queues, names, started_at_ms, heartbeat_at_ms, alive_until_ms
from cairnq_workers
where alive_until_ms > :now_ms
order by started_at_ms asc, worker_id asc;
