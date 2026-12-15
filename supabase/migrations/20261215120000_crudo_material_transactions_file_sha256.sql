-- Bug #374: a receipt with no printed receipt number was saved again on every scan, because the
-- scanned file's fingerprint was never stored. Keep the file's SHA-256 so Crudobot can catch a
-- second scan of the same file for the same project, and let the database refuse a second row
-- when two previews of the same file are saved at once. Existing rows keep a null fingerprint,
-- which the partial index ignores.
alter table public.crudo_material_transactions
  add column file_sha256 text;

create unique index crudo_material_transactions_project_file_sha256_key
  on public.crudo_material_transactions using btree (project_id, file_sha256)
  where file_sha256 is not null;
