-- Read-only sizing queries for the data inconsistencies catalogued on the Taiga wiki page
-- `data-model-review` (story #473). Run them against the hosted project only in a session Jon
-- supervises (docs/database-migrations.md, section 6); they never write.
--
-- Every query is preceded by `-- query: <id> <name>` and returns rows of
-- (check_name, n, sample): a count and at most 10 sample ids, never names, phones or note text.
-- Person labels (worker, calendar_key, ...) are the one exception, in query DM-01.

-- query: DM-04 oven-mismatch-projects
-- Non-zero n: customers with an open job (any status but completed, so closeout too) but no Oven (chisme_active) row.
select 'open job without oven row' as check_name,
       count(*) as n,
       (array_agg(c.id order by c.id))[1:10]::text as sample
from (
    select distinct p.contact_id as id
    from crudo_projects p
    where p.status is distinct from 'completed'
      and p.contact_id is not null
      and not exists (select 1 from chisme_active a where a.contact_id = p.contact_id)
) c;

-- query: DM-04 oven-mismatch-oven-rows
-- Non-zero n: Oven rows whose customer has no open (status other than completed) job.
select 'oven row without open job' as check_name,
       count(*) as n,
       (array_agg(a.id order by a.id))[1:10]::text as sample
from chisme_active a
where not exists (
    select 1 from crudo_projects p
    where p.contact_id = a.contact_id and p.status is distinct from 'completed'
);

-- query: DM-07 stale-active-project-cards
-- Non-zero n: contacts marked active_project that have no Oven row.
select 'active_project contact without oven row' as check_name,
       count(*) as n,
       (array_agg(c.id order by c.id))[1:10]::text as sample
from chisme_contacts c
where c.status = 'active_project'
  and not exists (select 1 from chisme_active a where a.contact_id = c.id);

-- query: DM-05 task-tables
-- Size of the two task tables: Metichebot's list and Crudobot's job tasks by status.
select 'metiche_project_tasks total' as check_name, count(*) as n, null::text as sample
from metiche_project_tasks
union all
select 'metiche_project_tasks completed', count(*), null::text
from metiche_project_tasks
where completed
union all
select 'crudo_project_tasks status=' || coalesce(status, '(null)'), count(*), null::text
from crudo_project_tasks
group by status;

-- query: DM-06 project-level-labor
-- Non-zero n: labor rows not tied to a task, and tasks whose actual_minutes differs from their labor.
select 'labor entries without task' as check_name,
       count(*) as n,
       'minutes=' || coalesce(sum(actual_minutes), 0) as sample
from crudo_labor_entries
where task_id is null
union all
select 'tasks whose actual_minutes differs from labor sum',
       count(*),
       (array_agg(t.id order by t.id))[1:10]::text
from crudo_project_tasks t
where coalesce(t.actual_minutes, 0) <> coalesce(
    (select sum(l.actual_minutes) from crudo_labor_entries l where l.task_id = t.id), 0);

-- query: DM-18 duplicate-task-order
-- Non-zero n: (project, task_order) pairs used by more than one task (tasks with no order are ignored).
select 'duplicate (project_id, task_order)' as check_name,
       count(*) as n,
       (array_agg(d.project_id order by d.project_id))[1:10]::text as sample
from (
    select project_id, task_order
    from crudo_project_tasks
    where task_order is not null
    group by project_id, task_order
    having count(*) > 1
) d;

-- query: DM-15 duplicate-customers
-- Non-zero n: customers sharing a phone number (digits only) or a name (lower, trimmed).
select 'contacts sharing a phone' as check_name,
       coalesce(sum(cnt), 0)::bigint as n,
       null::text as sample
from (
    select count(*) as cnt
    from chisme_contacts
    where regexp_replace(coalesce(phone, ''), '\D', '', 'g') <> ''
    group by regexp_replace(phone, '\D', '', 'g')
    having count(*) > 1
) p
union all
select 'contacts sharing a name',
       coalesce(sum(cnt), 0)::bigint,
       null::text
from (
    select count(*) as cnt
    from chisme_contacts
    where lower(trim(coalesce(name, ''))) <> ''
    group by lower(trim(name))
    having count(*) > 1
) n;

-- query: DM-15 contacts-without-journal
-- Contacts with no journal entry, by source (Crudobot-created contacts have none).
select 'contact without journal, source=' || coalesce(c.source, '(null)') as check_name,
       count(*) as n,
       (array_agg(c.id order by c.id))[1:10]::text as sample
from chisme_contacts c
where not exists (select 1 from chisme_journals j where j.contact_id = c.id)
group by c.source;

-- query: DM-02 unmatched-quest-customers
-- Non-zero n: Obi Juan quests whose customer_name matches no contact name.
select 'quest customer_name matches no contact' as check_name,
       count(*) as n,
       (array_agg(q.quest_id order by q.quest_id))[1:10]::text as sample
from obijuan_quests q
where not exists (
    select 1 from chisme_contacts c where lower(c.name) = lower(q.customer_name)
);

-- query: #199 quest-key-mismatch
-- Expected 0: assignments whose quest_id is a Crudo project id.
select 'assignment quest_id equals a crudo project id' as check_name,
       count(*) as n,
       (array_agg(a.id order by a.id))[1:10]::text as sample
from obijuan_quest_assignments a
where a.quest_id in (select p.id::text from crudo_projects p);

-- query: DM-01 identity-spread
-- Distinct person labels by table and column, with row counts (labels, not customer data).
select 'crudo_labor_entries.worker=' || coalesce(worker, '(null)') as check_name, count(*) as n, null::text as sample
from crudo_labor_entries group by worker
union all
select 'daily_tasks.calendar_key=' || coalesce(calendar_key, '(null)'), count(*), null::text
from daily_tasks group by calendar_key
union all
select 'metiche_ping_preferences.user_id=' || coalesce(user_id, '(null)'), count(*), null::text
from metiche_ping_preferences group by user_id
union all
select 'metiche_routines.user_id=' || coalesce(user_id, '(null)'), count(*), null::text
from metiche_routines group by user_id
union all
select 'metiche_important_items.person=' || coalesce(person, '(null)'), count(*), null::text
from metiche_important_items group by person
union all
select 'obijuan_quest_assignments.worker_name=' || coalesce(worker_name, '(null)'), count(*), null::text
from obijuan_quest_assignments group by worker_name;

-- query: DM-10 inventory-duplicates
-- Non-zero n: duplicate item and location pairs, event items with no inventory row, items in no zone.
select 'inventory_items duplicated on (item_name, location)' as check_name,
       count(*) as n,
       null::text as sample
from (
    select 1
    from inventory_items
    group by lower(item_name), upper(location)
    having count(*) > 1
) d
union all
select 'material_events item_name with no inventory item',
       count(distinct lower(e.item_name)),
       null::text
from material_events e
where not exists (select 1 from inventory_items i where lower(i.item_name) = lower(e.item_name))
union all
select 'inventory_items location is not a garage zone cell',
       count(*),
       (array_agg(i.id order by i.id))[1:10]::text
from inventory_items i
where not exists (select 1 from garage_zones z where upper(z.cell) = upper(i.location));

-- query: DM-12 status-vocabulary
-- Every status value in use, by table, with counts, for each table with a status column in the migrations.
select 'chisme_contacts.status=' || coalesce(status, '(null)') as check_name, count(*) as n, null::text as sample
from chisme_contacts group by status
union all
select 'chisme_contacts_zero_value_backup.status=' || coalesce(status, '(null)'), count(*), null::text
from chisme_contacts_zero_value_backup group by status
union all
select 'chisme_leads.status=' || coalesce(status, '(null)'), count(*), null::text
from chisme_leads group by status
union all
select 'chisme_opportunities.status=' || coalesce(status, '(null)'), count(*), null::text
from chisme_opportunities group by status
union all
select 'cholo_job_steps.status=' || coalesce(status, '(null)'), count(*), null::text
from cholo_job_steps group by status
union all
select 'cholobots_visitors.status=' || coalesce(status, '(null)'), count(*), null::text
from cholobots_visitors group by status
union all
select 'crudo_project_tasks.status=' || coalesce(status, '(null)'), count(*), null::text
from crudo_project_tasks group by status
union all
select 'crudo_projects.status=' || coalesce(status, '(null)'), count(*), null::text
from crudo_projects group by status
union all
select 'crudobot_jobs.status=' || coalesce(status, '(null)'), count(*), null::text
from crudobot_jobs group by status
union all
select 'metiche_important_items.status=' || coalesce(status, '(null)'), count(*), null::text
from metiche_important_items group by status
union all
select 'metiche_ping_schedules.status=' || coalesce(status, '(null)'), count(*), null::text
from metiche_ping_schedules group by status
union all
select 'metiche_reprogramming_logs.status=' || coalesce(status, '(null)'), count(*), null::text
from metiche_reprogramming_logs group by status
union all
select 'metiche_time_sessions.status=' || coalesce(status, '(null)'), count(*), null::text
from metiche_time_sessions group by status
union all
select 'metiche_wakeups.status=' || coalesce(status, '(null)'), count(*), null::text
from metiche_wakeups group by status
union all
select 'obijuan_quest_assignments.status=' || coalesce(status, '(null)'), count(*), null::text
from obijuan_quest_assignments group by status
union all
select 'obijuan_quests.status=' || coalesce(status, '(null)'), count(*), null::text
from obijuan_quests group by status
union all
select 'obijuan_timecards.status=' || coalesce(status, '(null)'), count(*), null::text
from obijuan_timecards group by status
union all
select 'transport_gigs.status=' || coalesce(status, '(null)'), count(*), null::text
from transport_gigs group by status
union all
select 'vuelta_interests.status=' || coalesce(status, '(null)'), count(*), null::text
from vuelta_interests group by status
union all
select 'vuelta_items.status=' || coalesce(status, '(null)'), count(*), null::text
from vuelta_items group by status
union all
select 'vuelta_routes.status=' || coalesce(status, '(null)'), count(*), null::text
from vuelta_routes group by status
union all
select 'vuelta_transactions.status=' || coalesce(status, '(null)'), count(*), null::text
from vuelta_transactions group by status
union all
select 'vuelta_transport_bids.status=' || coalesce(status, '(null)'), count(*), null::text
from vuelta_transport_bids group by status
union all
select 'vuelta_transport_jobs.status=' || coalesce(status, '(null)'), count(*), null::text
from vuelta_transport_jobs group by status
union all
select 'wtp_estimate_events.status=' || coalesce(status, '(null)'), count(*), null::text
from wtp_estimate_events group by status
union all
select 'zz_archive_chisme_communication_queue.status=' || coalesce(status, '(null)'), count(*), null::text
from zz_archive_chisme_communication_queue group by status;

-- query: DM-13 receipts-without-items
-- Non-zero n: material receipts with no line items.
select 'material transaction without items' as check_name,
       count(*) as n,
       (array_agg(t.id order by t.id))[1:10]::text as sample
from crudo_material_transactions t
where not exists (
    select 1 from crudo_material_transaction_items i where i.transaction_id = t.id
);

-- query: DM-28 gig-items
-- Non-zero n: delivery gigs whose item_id is not a number or matches no marketplace item.
select 'transport_gigs item_id not numeric or no vuelta item' as check_name,
       count(*) as n,
       (array_agg(g.id order by g.id))[1:10]::text as sample
from transport_gigs g
where g.item_id !~ '^[0-9]+$'
   or not exists (select 1 from vuelta_items v where v.id::text = g.item_id);

-- query: #196 unreferenced-tables
-- Row count of each table no bot or dashboard names.
select 'chisme_contacts_zero_value_backup' as check_name, count(*) as n, null::text as sample from chisme_contacts_zero_value_backup
union all select 'chisme_interactions', count(*), null::text from chisme_interactions
union all select 'chisme_load_events', count(*), null::text from chisme_load_events
union all select 'cholo_build_steps', count(*), null::text from cholo_build_steps
union all select 'cholo_build_templates', count(*), null::text from cholo_build_templates
union all select 'cholo_job_builds', count(*), null::text from cholo_job_builds
union all select 'cholo_job_equipment', count(*), null::text from cholo_job_equipment
union all select 'cholo_job_observations', count(*), null::text from cholo_job_observations
union all select 'cholo_job_steps', count(*), null::text from cholo_job_steps
union all select 'cholobots_visitors', count(*), null::text from cholobots_visitors
union all select 'companies', count(*), null::text from companies
union all select 'company_members', count(*), null::text from company_members
union all select 'crudo_project_materials', count(*), null::text from crudo_project_materials
union all select 'crudobot_jobs', count(*), null::text from crudobot_jobs
union all select 'guard_job_items', count(*), null::text from guard_job_items
union all select 'guard_job_transactions', count(*), null::text from guard_job_transactions
union all select 'hcp_customer_export', count(*), null::text from hcp_customer_export
union all select 'metiche_goals', count(*), null::text from metiche_goals
union all select 'metiche_time_sessions', count(*), null::text from metiche_time_sessions
union all select 'metiche_weekly_plans', count(*), null::text from metiche_weekly_plans
union all select 'vuelta_transport_bids', count(*), null::text from vuelta_transport_bids
union all select 'vuelta_transport_jobs', count(*), null::text from vuelta_transport_jobs
union all select 'wtp_estimate_events', count(*), null::text from wtp_estimate_events
union all select 'users', count(*), null::text from users
union all select 'zz_archive_chisme_communication_queue', count(*), null::text from zz_archive_chisme_communication_queue;

-- query: DM-23 hidden-notes
-- Non-zero n: journal entries and note rows of contacts that customers.html hides (do not pursue, lifetime value
-- missing or <= 0, or hotlist temperature outside 0..50), because of the leftover read policy.
-- Notes are counted through journal_id, the way customers.html reads them.
select 'journal entries of hidden contacts' as check_name,
       count(*) as n,
       (array_agg(j.id order by j.id))[1:10]::text as sample
from chisme_journals j
join (
    select c.id
    from chisme_contacts c
    where c.do_not_pursue is true
       or c.lifetime_value is null
       or c.lifetime_value <= 0
       or c.hotlist_temperature is null
       or c.hotlist_temperature < 0
       or c.hotlist_temperature > 50
) h on h.id = j.contact_id
union all
select 'note rows of hidden contacts (via journal_id)',
       count(*),
       (array_agg(nt.id order by nt.id))[1:10]::text
from chisme_notes nt
join chisme_journals j on j.id = nt.journal_id
join (
    select c.id
    from chisme_contacts c
    where c.do_not_pursue is true
       or c.lifetime_value is null
       or c.lifetime_value <= 0
       or c.hotlist_temperature is null
       or c.hotlist_temperature < 0
       or c.hotlist_temperature > 50
) h on h.id = j.contact_id;

-- query: DM-11 timestamp-skew
-- Labor started in the future (naive and aware clocks mixed), and the created_at range of each Crudo table.
select 'crudo_labor_entries started_at in the future' as check_name,
       count(*) filter (where started_at > now()) as n,
       null::text as sample
from crudo_labor_entries
union all
select 'crudo_projects created_at ' || coalesce(min(created_at)::text, '-') || ' .. ' || coalesce(max(created_at)::text, '-'), count(*), null::text
from crudo_projects
union all
select 'crudo_project_tasks created_at ' || coalesce(min(created_at)::text, '-') || ' .. ' || coalesce(max(created_at)::text, '-'), count(*), null::text
from crudo_project_tasks
union all
select 'crudo_labor_entries created_at ' || coalesce(min(created_at)::text, '-') || ' .. ' || coalesce(max(created_at)::text, '-'), count(*), null::text
from crudo_labor_entries
union all
select 'crudo_material_transactions created_at ' || coalesce(min(created_at)::text, '-') || ' .. ' || coalesce(max(created_at)::text, '-'), count(*), null::text
from crudo_material_transactions
union all
select 'crudo_material_transaction_items created_at ' || coalesce(min(created_at)::text, '-') || ' .. ' || coalesce(max(created_at)::text, '-'), count(*), null::text
from crudo_material_transaction_items
union all
select 'crudo_project_materials created_at ' || coalesce(min(created_at)::text, '-') || ' .. ' || coalesce(max(created_at)::text, '-'), count(*), null::text
from crudo_project_materials;
