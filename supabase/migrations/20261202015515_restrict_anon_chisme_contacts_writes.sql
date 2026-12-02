-- Bug #308: the baseline grants anon and authenticated ALL on chisme_contacts and anon has an
-- UPDATE policy with USING (true) WITH CHECK (true), so the dashboards' publishable key could
-- rewrite every column of every hotlist contact directly on the table, past the view #193 fixed.
--
-- 1. anon and authenticated keep SELECT only; anon gets UPDATE on the two columns the dashboards
--    save (mobile/customers.html). The security_invoker view chisme_dashboard_contacts checks
--    these base-table privileges as anon. The column grant follows the revoke because revoking a
--    table privilege also revokes the matching column privileges.
-- 2. One anon UPDATE policy over the hotlist range replaces the open policy and the narrower
--    "Refrigerator" policy, whose lifetime_value > 0 and 0..50 predicates would block bot-created,
--    Stovetop and do-not-pursue contacts from "Back to Fridge". New values must stay in -10..100.
--    Bots use the service-role key and are not affected. Story #43 replaces this with login and
--    tenant-scoped RLS.

revoke insert, update, delete, truncate, references, trigger
  on table public.chisme_contacts from anon, authenticated;
grant update (hotlist_temperature, do_not_pursue)
  on table public.chisme_contacts to anon;

drop policy if exists "Allow anon updates to chisme contacts" on public.chisme_contacts;
drop policy if exists "Refrigerator customers can update temperature" on public.chisme_contacts;
create policy "Hotlist contacts temperature can be updated" on public.chisme_contacts
  for update to anon
  using (hotlist_temperature between -10 and 100)
  with check (hotlist_temperature between -10 and 100);
