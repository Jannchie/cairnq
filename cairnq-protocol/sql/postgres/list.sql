-- List tasks, newest first, with optional filters (Postgres dialect). Every
-- filter param must be bound; pass NULL to skip it. The `::text` cast on each
-- filter pins the param's type so PG can plan the `IS NULL` branch (an untyped
-- param there is ambiguous). Supports chain queries via root_id /
-- correlation_id.
--
-- "Newest first" is `id desc`, not `created_at_ms desc`. An id is a ULID — its
-- leading 48 bits are the millisecond it was minted in — so the two orders
-- agree to within the same millisecond, and the id's is the one an index
-- already holds: the primary key. Ordered by created_at_ms, which nothing
-- indexes, every call sorted the whole table (or everything a filter matched)
-- to return its first hundred rows.
--
-- :before_id is the cursor: the id of the last task of the previous page. It
-- makes the next page a range on that same index — a seek to the cursor, then
-- :limit rows — where :offset walks and throws away everything before it, and
-- repeats or skips rows when tasks are submitted between two pages. :offset
-- stays for callers that already pass it.
-- params: status, queue, name, root_id, correlation_id, before_id, limit, offset
select * from cairnq_tasks
where (:status::text is null or status = :status)
  and (:queue::text is null or queue = :queue)
  and (:name::text is null or name = :name)
  and (:root_id::text is null or root_id = :root_id)
  and (:correlation_id::text is null or correlation_id = :correlation_id)
  and (:before_id::text is null or id < :before_id)
order by id desc
limit :limit offset :offset;
