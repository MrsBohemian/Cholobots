-- Bug #385: Chismebot copies lead notes onto a customer card (chisme_notes) when a lead is linked
-- and when a processing note is saved on a linked lead. Those copies were de-duplicated by note
-- text and by an in-memory marker, so two leads with identical notes lost one copy, and a retry
-- after a restart could add a copy twice. Each copy now records the lead it came from and a key
-- for that copy, and the database refuses a second row with the same (card, lead, key).
-- Both columns are nullable: notes that are not lead copies, and copies made before this
-- migration, leave them null, and NULLs never collide in a unique index.
alter table public.chisme_notes
  add column source_lead_id uuid references public.chisme_leads (id) on delete set null,
  add column source_key text;

alter table public.chisme_notes
  add constraint chisme_notes_lead_copy_key unique (contact_id, source_lead_id, source_key);
