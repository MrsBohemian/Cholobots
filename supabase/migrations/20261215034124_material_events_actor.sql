-- Bug #56: Guardabot's inventory history did not say who changed the stock. Every new
-- material_events row records the Discord user, channel and server that made the change.
-- Older rows keep null: nobody knows who made them.
alter table public.material_events
  add column discord_user_id text,
  add column channel_id text,
  add column guild_id text;
