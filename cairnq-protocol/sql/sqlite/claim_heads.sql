-- The priority of the first row each name's draw would take (SQLite dialect).
-- A worker that draws several names separately asks this once per claim
-- transaction, before the draws, to decide which of them goes first: priority
-- has to mean the same thing whether two names share a draw or not, and without
-- this it only orders rows inside one draw.
--
-- One row per name that has a due task; a name with none is absent, which lets
-- the caller skip its draw rather than spend a statement to claim nothing.
--
-- Each (queue, name) pair is its own index probe: both equalities pin the
-- leading columns of cairnq_tasks_claim_name_idx, so the scalar subquery reads
-- that pair's rows in claim order and stops at the first due one. A single
-- `group by name` over the filter would aggregate the whole backlog instead.
-- Like the claim itself, it walks any higher-priority rows that are not due yet.
-- params: queues (json array), names (json array), now_ms
select name, max(priority) as priority
from (
    select n.value as name,
           (select t.priority from cairnq_tasks t
            where t.status = 'queued'
              and t.queue = q.value
              and t.name = n.value
              and t.run_at_ms <= :now_ms
            order by t.priority desc, t.run_at_ms asc, t.id asc
            limit 1) as priority
    from json_each(:names) as n, json_each(:queues) as q
)
where priority is not null
group by name;
