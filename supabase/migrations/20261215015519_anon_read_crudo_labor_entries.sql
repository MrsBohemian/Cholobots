-- Bug #194: crudo_labor_entries has RLS enabled and no policy, so the dashboards' publishable
-- (anon) key reads zero rows with no error and mobile/jobcost.html never shows the Metiche labor
-- observations in SHOW THE GUTS. This matches the sibling "Allow public read crudo project tasks"
-- policy. Read only: with no INSERT, UPDATE or DELETE policy, RLS still blocks anon writes.
-- Bots use the service-role key and are not affected. Story #43 replaces this with login and
-- tenant-scoped RLS.

create policy "Allow public read crudo labor entries" on public.crudo_labor_entries
  for select to anon
  using (true);
