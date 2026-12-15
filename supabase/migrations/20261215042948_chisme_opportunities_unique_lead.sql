-- Bug #383: chisme_opportunities had no unique key on lead_id, so two writers promoting the same
-- lead could each insert an opportunity. Keep the oldest row for each lead, move any Crudo
-- project that points at a duplicate onto it, then let the database refuse a second row.
-- One DO block is one statement, so the lock holds until the constraint exists and a live bot
-- cannot add a duplicate mid-dedupe (the CLI does not wrap a migration file in a transaction).
do $$
begin
  lock table public.chisme_opportunities in share row exclusive mode;

  create temporary table chisme_opportunities_dupes as
  select id, kept_id
  from (
    select id,
           first_value(id) over w as kept_id,
           row_number() over w as rn
    from public.chisme_opportunities
    where lead_id is not null
    window w as (
      partition by lead_id
      order by created_at asc nulls last, id asc
    )
  ) ranked
  where rn > 1;

  update public.crudo_projects p
  set opportunity_id = d.kept_id
  from chisme_opportunities_dupes d
  where p.opportunity_id = d.id;

  delete from public.chisme_opportunities o
  using chisme_opportunities_dupes d
  where o.id = d.id;

  drop table chisme_opportunities_dupes;

  alter table public.chisme_opportunities
    add constraint chisme_opportunities_lead_id_key unique (lead_id);

  -- The unique constraint's index replaces the baseline index on the same column.
  drop index if exists public.idx_chisme_opportunities_lead;
end
$$;
