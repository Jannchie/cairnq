-- Remove a worker that is stopping, and every row whose beat has lapsed.
--
-- One statement for both because both are the same fact — this row no longer
-- describes a running worker — and because the lapsed rows have no owner left
-- to remove them: every beat runs this with :worker_id null, so the table is
-- swept by whoever is still alive. A stopping worker passes its own id and
-- disappears at once instead of lingering until its last promise runs out.
-- params: worker_id
delete from cairnq_workers
where worker_id = :worker_id::text
   or alive_until_ms <= (extract(epoch from now()) * 1000)::bigint
returning worker_id;
