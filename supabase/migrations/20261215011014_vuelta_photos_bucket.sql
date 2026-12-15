-- Bug #13: Vueltabot copies each !tengo listing photo here, because Discord
-- attachment links are signed and expire. The bucket is public so Discord
-- embeds and the dashboards can load the photos; only the service-role key
-- (the bot) writes to it, since no storage.objects policy grants anyone else.
insert into storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
values ('vuelta-photos', 'vuelta-photos', true, 26214400, array['image/*'])
on conflict (id) do nothing;
