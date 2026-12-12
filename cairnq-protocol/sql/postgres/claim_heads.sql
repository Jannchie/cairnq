-- The priority of the first row each name's draw would take (Postgres dialect).
-- A worker that draws several names separately asks this once per claim
-- transaction, before the draws, to decide which of them goes first: priority
-- has to mean the same thing whether two names share a draw or not, and without
-- this it only orders rows inside one draw.
--
-- One row per name that has a due task; a name with none is absent, which lets
-- the caller skip its draw rather than spend a statement to claim nothing.
--
-- Each (queue, name) pair is its own index probe: both equalities pin the
-- leading columns of cairnq_tasks_claim_name_idx, so the lateral reads that
-- pair's rows in claim order and stops at the first due one. A single
-- `group by name` over the filter would aggregate the whole backlog instead.
-- Like the claim itself, it walks any higher-priority rows that are not due yet.
--
-- No FOR UPDATE: this is a read to order by, not a reservation. A head another
-- worker is claiming right now is still reported; the draw that follows skips
-- it (SKIP LOCKED) and takes what is behind it.
-- params: queues (text[]), names (text[])
select n.name as name, max(h.priority) as priority
from unnest(:names::text[]) as n(name)
cross join unnest(:queues::text[]) as q(queue)
cross join lateral (
    select priority from cairnq_tasks
    where status = 'queued'
      and queue = q.queue
      and name = n.name
      and run_at_ms <= (extract(epoch from clock_timestamp()) * 1000)::bigint
    order by priority desc, run_at_ms asc, id asc
    limit 1
) h
group by n.name;
