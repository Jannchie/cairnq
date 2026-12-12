-- Index the foreign key from cairnq_task_keys to the task it points at.
--
-- 0001 declared `task_id ... references cairnq_tasks(id) on delete cascade` and
-- indexed nothing but the primary key (`key`). Neither dialect indexes the
-- referencing side of a foreign key on its own, so every task row deleted has
-- to find its key rows by reading the whole key table: purge, which deletes in
-- batches, pays one full scan of cairnq_task_keys per task it removes. Measured
-- on v0.15.0 — SQLite, 100k keys, purging 1000 tasks: 5.25s, against 0.006s
-- with this index; Postgres, purging 1000 tasks: 3.3s. A deployment that keys
-- most of its tasks and runs retention is exactly the one that pays it, on
-- every sweep, and the cost grows with the number of keys it has kept.
--
-- Nothing in sql/ names the index: the cascade is the reader. An older SDK is
-- unaffected, as it only gains a faster delete.
--
-- A plain CREATE INDEX holds writes to cairnq_task_keys for the length of the
-- build. That table has one narrow row per key, so this is short where 0008's
-- rebuild of the claim indexes was not — but keyed submits wait behind it, and
-- so does whatever deletes a task (purge, retention), since the cascade writes
-- this table.
create index if not exists cairnq_task_keys_task_idx on cairnq_task_keys (task_id);

update cairnq_meta set value = '11' where key = 'schema_version';
