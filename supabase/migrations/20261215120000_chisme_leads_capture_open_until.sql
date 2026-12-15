-- Bug #382: a !lead capture still being typed is saved as an 'unprocessed' chisme_leads row, and only the
-- capturing process knew it was still open, so another process (or the same one after a restart) offered
-- the half-typed lead in !leads. The capture now holds the row until this time: every note it saves
-- pushes it forward, `done` clears it, and a capture left idle past it returns to the Lead Inbox.
alter table public.chisme_leads
  add column capture_open_until timestamp with time zone;

comment on column public.chisme_leads.capture_open_until is
  'Set while a !lead capture is still being typed (null once done); the Lead Inbox hides the row until then.';
