-- Bug #195: chisme_active (the Oven) had no unique key on contact_id, so two writers could put
-- the same customer in the Oven twice. Keep the most recently updated row for each contact,
-- then let the database refuse a second row.
delete from public.chisme_active a
using (
  select id,
         row_number() over (
           partition by contact_id
           order by coalesce(updated_at, created_at) desc nulls last, created_at desc nulls last, id desc
         ) as rn
  from public.chisme_active
  where contact_id is not null
) ranked
where a.id = ranked.id
  and ranked.rn > 1;

alter table public.chisme_active
  add constraint chisme_active_contact_id_key unique (contact_id);

-- The unique constraint's index replaces the rehearsal index on the same column.
drop index if exists public.chisme_active_contact_id_idx;
