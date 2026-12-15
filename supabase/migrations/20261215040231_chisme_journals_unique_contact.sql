-- Bug #378: chisme_journals had no unique key on contact_id and ensure_journal is a
-- select-then-insert, so two writers could each create a contact's first journal. Readers use one
-- journal per contact, hiding the notes filed under the other. Keep each contact's oldest journal,
-- move the other journals' notes onto it, fill its empty fields from them, then let the database
-- refuse a second journal.

-- The Supabase CLI does not wrap a migration in a transaction, and the lock needs one.
begin;

-- Bots may be writing while this runs: hold off journal and note writes (reads still work) until the
-- constraint is in, so a journal added after the snapshot cannot fail it and a note added to a
-- journal being merged cannot be cascaded away with it. Notes first: a note insert locks chisme_notes
-- and then chisme_journals (its foreign key), and the same order cannot deadlock with it.
lock table public.chisme_notes, public.chisme_journals in share row exclusive mode;

create temporary table chisme_journal_merge as
select id,
       first_value(id) over (
         partition by contact_id
         order by created_at asc nulls last, id
       ) as keep_id
from public.chisme_journals
where contact_id is not null;

delete from chisme_journal_merge where id = keep_id;

update public.chisme_notes n
set journal_id = m.keep_id
from chisme_journal_merge m
where n.journal_id = m.id;

update public.chisme_journals k
set title = coalesce(k.title, f.title),
    entry = coalesce(k.entry, f.entry),
    mood = coalesce(k.mood, f.mood),
    temperature_before = coalesce(k.temperature_before, f.temperature_before),
    temperature_after = coalesce(k.temperature_after, f.temperature_after),
    created_by = coalesce(k.created_by, f.created_by)
from (
  select m.keep_id,
         (array_agg(j.title order by j.created_at, j.id) filter (where j.title is not null))[1] as title,
         (array_agg(j.entry order by j.created_at, j.id) filter (where j.entry is not null))[1] as entry,
         (array_agg(j.mood order by j.created_at, j.id) filter (where j.mood is not null))[1] as mood,
         (array_agg(j.temperature_before order by j.created_at, j.id)
           filter (where j.temperature_before is not null))[1] as temperature_before,
         (array_agg(j.temperature_after order by j.created_at, j.id)
           filter (where j.temperature_after is not null))[1] as temperature_after,
         (array_agg(j.created_by order by j.created_at, j.id) filter (where j.created_by is not null))[1] as created_by
  from chisme_journal_merge m
  join public.chisme_journals j on j.id = m.id
  group by m.keep_id
) f
where k.id = f.keep_id;

-- The notes were moved above, so the cascade to chisme_notes deletes nothing.
delete from public.chisme_journals j
using chisme_journal_merge m
where j.id = m.id;

drop table chisme_journal_merge;

alter table public.chisme_journals
  add constraint chisme_journals_contact_id_key unique (contact_id);

commit;
