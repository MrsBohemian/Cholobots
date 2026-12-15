-- Bug #374: a receipt with no printed receipt number was saved again on every scan, because the
-- scanned file's fingerprint was never stored. Keep the file's SHA-256 so Crudobot can catch a
-- second scan of the same file for the same project. Existing rows keep a null fingerprint.
alter table public.crudo_material_transactions
  add column file_sha256 text;

create index crudo_material_transactions_project_file_sha256_idx
  on public.crudo_material_transactions using btree (project_id, file_sha256);
