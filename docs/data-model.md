# Data model

One picture of the data the bots and the phone dashboards keep in Supabase: what each table holds, how the tables point at each other, and who reads and writes them. The schema of record is [`supabase/migrations/`](../supabase/migrations/); this page is the map of it. The known inconsistencies between the bots (what counts as a customer, a job, a worker, a time) and the proposed target model are work items, so they live on the Taiga wiki page [`data-model-review`](https://backlog.growthgarage.org/project/cholo-bots/wiki/data-model-review), not here. This page describes only what exists today.

[`tests/unit/test_data_model_doc.py`](../tests/unit/test_data_model_doc.py) checks this page against the migrations: every table and view must appear in a diagram, every foreign key must be drawn as a solid line, and no solid line may exist without a foreign key. A schema change updates this page in the same PR.

## How to read the diagrams

- **Solid line**: a real foreign key. `}o--||` is a required parent, `}o--o|` an optional (nullable) one, and `|o--o|` an optional parent whose child column is also unique (at most one child row per parent).
- **Dotted line**: rows matched by free text, a column with no foreign key, or a different id type. The label names the column and its type.
- Each entity lists its primary key (`PK`), its foreign key columns (`FK`), and the columns other modules match on. It does not list every column: `chisme_contacts` alone has 40.
- An entity drawn with no columns is a stub that belongs to another section; its columns are listed where it is defined.

## Customers (Chismebot)

Chismebot writes every table here (`bots/chismebot.py`, first references at `:296` journals, `:482` active, `:757` leads, `:1144` opportunities). Crudobot reads `chisme_contacts` for customer lookups (`bots/crudobot.py:474`) and deletes a customer's `chisme_active` row when closeout closes their last open job (`:1189`). Metichebot reads the contacts. The dashboards `customers.html` and `loadbar.html` read the contacts, active, journal and note tables with the publishable key; anon may update only `hotlist_temperature` and `do_not_pursue`, and reads contacts through the `chisme_dashboard_contacts` view.

```mermaid
erDiagram
    chisme_contacts {
        uuid id PK
        text name "ilike lookups"
        text phone "raw, several spellings"
        text hcp_customer_id "Housecall Pro import key, no bot reads it"
        int hotlist_temperature "anon-writable, -10..100"
        text status
    }
    chisme_active {
        uuid id PK
        uuid contact_id FK
        int burner_position "Oven burner slot"
        text active_owner "default Daniel"
        date next_followup_date
    }
    chisme_journals {
        uuid id PK
        uuid contact_id FK
        text journal_type
        text entry
        text created_by "Discord username"
    }
    chisme_notes {
        uuid id PK
        uuid journal_id FK
        uuid contact_id FK
        uuid source_lead_id FK
        text note_text
        text created_by "Discord username"
    }
    chisme_leads {
        uuid id PK
        uuid contact_id FK
        text raw_notes
        text status "default unprocessed"
        text captured_by "Discord username"
    }
    chisme_opportunities {
        uuid id PK
        uuid lead_id FK
        uuid contact_id FK
        text opportunity_name
        text pipeline_stage
        text status "default open"
    }
    chisme_dashboard_contacts }o..|| chisme_contacts : "view of chisme_contacts"
    chisme_active |o--o| chisme_contacts : "contact_id"
    chisme_journals |o--o| chisme_contacts : "contact_id"
    chisme_notes }o--o| chisme_contacts : "contact_id"
    chisme_notes }o--o| chisme_journals : "journal_id"
    chisme_notes }o--o| chisme_leads : "source_lead_id"
    chisme_leads }o--o| chisme_contacts : "contact_id"
    chisme_opportunities }o--o| chisme_contacts : "contact_id"
    chisme_opportunities }o--o| chisme_leads : "lead_id"
```

## Jobs and job costing (Crudobot)

Crudobot owns the job (`crudo_projects`), its tasks, materials and receipts (`bots/crudobot.py:456` projects, `:559` tasks, `:411` receipts). Metichebot inserts `crudo_labor_entries` for each time block when a `!mtoday` session is linked to a job (`bots/metichebot.py:860`) and Crudobot sums them per task in `!crudotime` and `!crudoclose`. `jobcost.html` reads projects, tasks, labor entries and receipts. The worker on a labor entry is a person name as text.

```mermaid
erDiagram
    crudo_projects {
        uuid id PK
        uuid contact_id FK
        uuid opportunity_id FK
        text project_name "matched by ilike and by Metichebot"
        text status
    }
    crudo_project_tasks {
        uuid id PK
        uuid project_id FK
        text task_name "matched by Metichebot daily_tasks.task"
    }
    crudo_labor_entries {
        uuid id PK
        uuid project_id FK
        uuid task_id FK
        text worker "person name text"
        int actual_minutes
    }
    crudo_material_transactions {
        uuid id PK
        uuid project_id FK
        text receipt_number
    }
    crudo_material_transaction_items {
        uuid id PK
        uuid transaction_id FK
        uuid project_id FK
        uuid project_material_id FK
    }
    crudo_project_materials {
        uuid id PK
        uuid project_id FK
    }
    crudo_projects }o--|| chisme_contacts : "contact_id"
    crudo_projects }o--o| chisme_opportunities : "opportunity_id"
    crudo_project_tasks }o--|| crudo_projects : "project_id"
    crudo_labor_entries }o--|| crudo_projects : "project_id"
    crudo_labor_entries }o--o| crudo_project_tasks : "task_id"
    crudo_material_transactions }o--|| crudo_projects : "project_id"
    crudo_material_transaction_items }o--|| crudo_material_transactions : "transaction_id"
    crudo_material_transaction_items }o--|| crudo_projects : "project_id"
    crudo_material_transaction_items }o--o| crudo_project_materials : "project_material_id"
    crudo_project_materials }o--|| crudo_projects : "project_id"
```

## Day planning and time (Metichebot)

Metichebot keeps each person's day (`daily_tasks`, keyed by a person string, not by a user row), their pings, routines, wake-ups and important items (`bots/metichebot.py:445` daily tasks, `:1064` project tasks, `:1220` ping schedules). The weekly plan goes through `db/database.py:240`. `loadbar.html`, `time.html` and `money.html` read `daily_tasks`, `metiche_project_tasks`, `metiche_weekly` and `metiche_important_items`.

```mermaid
erDiagram
    daily_tasks {
        uuid id PK
        uuid company_id FK
        text user_id "person string, not a users row"
        text calendar_key "person key, unknown:id for others"
        text task "matches crudo_project_tasks.task_name by text"
    }
    metiche_project_tasks {
        bigint id PK
        uuid contact_id FK
        text project_name "matches crudo_projects.project_name by text"
    }
    metiche_weekly {
        bigint id PK
        text discord_user
    }
    metiche_important_items {
        bigint id PK
        text person
    }
    metiche_ping_preferences {
        uuid id PK
        text user_id
    }
    metiche_ping_schedules {
        uuid id PK
        text user_id
        text channel_id
    }
    metiche_routines {
        uuid id PK
        text user_id
    }
    metiche_wakeups {
        uuid id PK
        text person
    }
    metiche_reprogramming_logs {
        uuid id PK
        text person
    }
    daily_tasks }o--o| companies : "company_id"
    metiche_project_tasks }o--|| chisme_contacts : "contact_id"
    metiche_project_tasks }o..o| crudo_projects : "project_name text"
    daily_tasks }o..o| crudo_project_tasks : "task text"
```

## Inventory (Guardabot)

Guardabot keeps the garage stock and its zones (`bots/guardabot.py:113` items, `:215` events, `:254` zones). `inventory.html` reads items and zones. No table here has a foreign key; the links are text.

```mermaid
erDiagram
    inventory_items {
        bigint id PK
        text item_name "matched by text"
        text location "garage_zones.cell"
    }
    material_events {
        bigint id PK
        text item_name "inventory_items.item_name"
        text job "job name text"
    }
    garage_zones {
        text cell PK
        text zone_name
    }
    inventory_items }o..o| garage_zones : "location text"
    material_events }o..o| inventory_items : "item_name text"
```

## Subcontractor quests (Obi Juan)

Obi Juan owns the quest tables and writes them from `bots/obijuan.py` (`:206` quests, `:268` notes, `:286` updates, `:346` assignments, `:422` owner time, `:524` timecards). Without a Supabase client it falls back to in-memory dicts. The keyword and pricing rules are read by the estimate helper (`:97`, `:109`). `jobcost.html` reads the quest assignments. The key of a quest is a text `quest_id`, not a uuid.

```mermaid
erDiagram
    obijuan_quests {
        text quest_id PK
        text customer_name "chisme_contacts.name by text"
        text status
    }
    obijuan_quest_assignments {
        uuid id PK
        text quest_id FK
        text worker_id
        numeric paid_amount
    }
    obijuan_quest_notes {
        uuid id PK
        text quest_id FK
    }
    obijuan_quest_updates {
        uuid id PK
        text quest_id FK
    }
    obijuan_owner_time {
        uuid id PK
        text quest_id FK
    }
    obijuan_timecards {
        uuid id PK
        text customer "text"
        text project "text"
        text person
    }
    wtp_category_keyword_rules {
        bigint id PK
        text category
    }
    wtp_category_pricing_rules {
        text category PK
    }
    obijuan_quest_assignments }o--|| obijuan_quests : "quest_id"
    obijuan_quest_notes }o--|| obijuan_quests : "quest_id"
    obijuan_quest_updates }o--|| obijuan_quests : "quest_id"
    obijuan_owner_time }o--|| obijuan_quests : "quest_id"
    obijuan_quests }o..o| chisme_contacts : "customer_name text"
    obijuan_timecards }o..o| crudo_projects : "customer and project text"
    obijuan_quest_assignments }o..o| crudo_projects : "quest_id text vs project uuid, no FK (#199)"
    wtp_category_keyword_rules }o..o| wtp_category_pricing_rules : "category text"
```

## Marketplace (Vueltabot)

Vueltabot writes the marketplace (`bots/vueltabot.py:306` items, `:614` routes, `:339` interests, `:842` transactions, `:1003` transport gigs). Item photos live in the public `vuelta-photos` storage bucket (migration `20261217180000_vuelta_photos_bucket.sql`); `vuelta_items.photo_url` holds the bucket URL. No dashboard reads these tables. `transport_gigs` is the table the bot uses for deliveries; `vuelta_transport_jobs` and its bids are in the unreferenced section.

```mermaid
erDiagram
    vuelta_items {
        bigint id PK
        text seller_discord_id "Discord id text"
        text item_name
        text photo_url "vuelta-photos bucket URL"
        text status
    }
    vuelta_routes {
        bigint id PK
        bigint item_id FK
    }
    vuelta_interests {
        bigint id PK
        text discord_user_id
    }
    vuelta_transactions {
        bigint id PK
        bigint item_id FK
    }
    transport_gigs {
        bigint id PK
        text item_id "text, no FK"
        text driver_discord_id
    }
    vuelta_routes }o--|| vuelta_items : "item_id"
    vuelta_transactions }o--|| vuelta_items : "item_id"
    transport_gigs }o..o| vuelta_items : "item_id text, no FK"
```

## People and businesses (groundwork, unused by code)

`users`, `companies` and `company_members` are the start of a multi-business model (epic #3). No bot or dashboard reads or writes `users` or `company_members`; the only live use is `daily_tasks.company_id`, which the bots leave empty.

```mermaid
erDiagram
    users {
        uuid id PK
        text display_name
        text discord_user_id "Discord id text"
    }
    companies {
        uuid id PK
        text name
    }
    company_members {
        uuid id PK
        uuid company_id FK
        uuid user_id FK
        text role
    }
    company_members }o--o| companies : "company_id"
    company_members }o--o| users : "user_id"
```

## Unreferenced by bots and dashboards (#196)

No bot module and no dashboard names these tables. They are kept until #196 and #337 decide what to do with them. The `cholo_*` tables are the manual-driven build tracker, `vuelta_transport_*` an unused delivery-bid design, and `guard_job_*` an older receipt design.

```mermaid
erDiagram
    chisme_contacts_zero_value_backup {
        uuid id "no primary key constraint"
        text name "copy of chisme_contacts rows"
    }
    zz_archive_chisme_communication_queue {
        bigint id PK
        bigint contact_id "bigint, contacts are uuid"
    }
    hcp_customer_export {
        bigint ID "Housecall Pro export, quoted column names"
    }
    chisme_interactions {
        bigint id PK
        bigint contact_id "bigint, contacts are uuid"
    }
    chisme_load_events {
        uuid id PK
        uuid contact_id "uuid, no FK"
    }
    cholobots_visitors {
        bigint id PK
        text name
    }
    crudobot_jobs {
        uuid id PK
        text quest_id "text, no FK"
        text project_slug
    }
    guard_job_transactions {
        uuid id PK
        text project_name "job name text"
    }
    guard_job_items {
        uuid id PK
        uuid transaction_id FK
    }
    metiche_goals {
        uuid id PK
        text user_id
    }
    metiche_time_sessions {
        uuid id PK
        text person
    }
    metiche_weekly_plans {
        uuid id PK
        text user_id
    }
    vuelta_transport_jobs {
        bigint id PK
        bigint item_id FK
        bigint transaction_id FK
        bigint selected_bid_id FK
    }
    vuelta_transport_bids {
        bigint id PK
        bigint transport_job_id FK
    }
    wtp_estimate_events {
        bigint id PK
        text customer_name "text"
    }
    cholo_build_templates {
        uuid id PK
        text template_key
    }
    cholo_build_steps {
        uuid id PK
        uuid template_id FK
    }
    cholo_job_builds {
        uuid id PK
        uuid template_id FK
        text project_id "text, no FK"
    }
    cholo_job_equipment {
        uuid id PK
        uuid job_id FK
    }
    cholo_job_observations {
        uuid id PK
        uuid job_id FK
    }
    cholo_job_steps {
        uuid id PK
        uuid job_id FK
        uuid template_step_id FK
    }
    chisme_interactions }o..o| chisme_contacts : "contact_id bigint, contacts are uuid"
    chisme_load_events }o..o| chisme_contacts : "contact_id uuid, no FK"
    zz_archive_chisme_communication_queue }o..o| chisme_contacts : "contact_id bigint, contacts are uuid"
    crudobot_jobs }o..o| obijuan_quests : "quest_id text, no FK"
    guard_job_transactions }o..o| crudo_projects : "project_name text"
    guard_job_items }o--|| guard_job_transactions : "transaction_id"
    vuelta_transport_jobs }o--|| vuelta_items : "item_id"
    vuelta_transport_jobs }o--|| vuelta_transactions : "transaction_id"
    vuelta_transport_jobs }o--o| vuelta_transport_bids : "selected_bid_id"
    vuelta_transport_bids }o--|| vuelta_transport_jobs : "transport_job_id"
    cholo_build_steps }o--|| cholo_build_templates : "template_id"
    cholo_job_builds }o--o| cholo_build_templates : "template_id"
    cholo_job_builds }o..o| crudo_projects : "project_id text, no FK"
    cholo_job_equipment }o--|| cholo_job_builds : "job_id"
    cholo_job_observations }o--|| cholo_job_builds : "job_id"
    cholo_job_steps }o--|| cholo_job_builds : "job_id"
    cholo_job_steps }o--o| cholo_build_steps : "template_step_id"
```

## Stores and who uses them

Supabase is not the only place data lives. The flowchart shows which bot or page reads and writes which store. Supabase nodes stand for the sections above, not for single tables. Dotted boxes are stores that are being removed or that vanish on restart.

```mermaid
flowchart LR
    subgraph Bots
        metiche[Metichebot]
        chisme[Chismebot]
        guarda[Guardabot]
        crudo[Crudobot]
        obi[Obi Juan]
        vuelta[Vueltabot]
        legacy[db/database.py]
    end
    subgraph Dashboards["mobile/ pages"]
        customers[customers.html]
        loadbar[loadbar.html]
        jobcost[jobcost.html]
        money[money.html]
        time[time.html]
        inventory[inventory.html]
        index[index.html]
    end
    subgraph Supabase
        sbCustomers[(Customers)]
        sbJobs[(Jobs and job costing)]
        sbDay[(Day planning and time)]
        sbInventory[(Inventory)]
        sbQuests[(Subcontractor quests)]
        sbMarket[(Marketplace)]
        bucket[(vuelta-photos bucket)]
    end
    subgraph Elsewhere["Not in Supabase"]
        sqlite[("SQLite GUARDABOT_DB<br/>being removed: #410")]
        json[("Crudobot JSON files<br/>being removed: #411")]
        memory["Obi Juan memory fallback"]
        sessions["Session dicts"]
        push["DATA_SERVICE_URL push"]
    end

    chisme -- "reads/writes" --> sbCustomers
    crudo -- "reads" --> sbCustomers
    metiche -- "reads" --> sbCustomers
    crudo -- "reads/writes" --> sbJobs
    metiche -- "reads, inserts labor entries" --> sbJobs
    metiche -- "reads/writes" --> sbDay
    guarda -- "reads/writes" --> sbInventory
    obi -- "reads/writes" --> sbQuests
    vuelta -- "reads/writes" --> sbMarket
    vuelta -- "writes" --> bucket
    legacy -- "writes metiche_checkins" --> sqlite
    metiche -- "calls" --> legacy
    crudo -- "reads/writes" --> json
    obi -- "reads/writes when client is None" --> memory
    chisme -- "reads/writes" --> sessions
    crudo -- "reads/writes" --> sessions
    metiche -- "reads/writes" --> sessions
    metiche -- "writes" --> push
    crudo -- "reads" --> push

    customers -- "reads, updates, deletes" --> sbCustomers
    customers -- "reads" --> sbJobs
    loadbar -- "reads" --> sbCustomers
    loadbar -- "reads" --> sbDay
    jobcost -- "reads" --> sbJobs
    jobcost -- "reads" --> sbCustomers
    jobcost -- "reads" --> sbQuests
    money -- "reads" --> sbDay
    time -- "reads" --> sbDay
    inventory -- "reads" --> sbInventory
```

`index.html` reads no table. What each page reads:

- `customers.html`: `crudo_projects`, `chisme_dashboard_contacts` (reads and updates), `crudo_project_tasks`, `chisme_active` (reads and deletes), `chisme_journals`, `chisme_notes`.
- `loadbar.html`: `daily_tasks`, `chisme_active`, `chisme_dashboard_contacts`, `metiche_project_tasks`.
- `jobcost.html`: `crudo_projects`, `chisme_contacts`, `crudo_material_transactions`, `crudo_labor_entries`, `crudo_project_tasks`, `obijuan_quest_assignments`.
- `money.html`: `metiche_weekly`, `metiche_important_items`.
- `time.html`: `metiche_weekly`.
- `inventory.html`: `garage_zones`, `inventory_items`.

### Stores outside Supabase

- **SQLite file** (`GUARDABOT_DB`, default `guardabot.db`, `db/database.py`): only `metiche_checkins` is live. Metichebot writes it (`bots/metichebot.py` around `:2600`, `:2912`, `:3355`, calls to `insert_metiche_checkin`) and nothing reads it. `guard_events`, `metiche_logs`, `crudo_reports` and a SQLite `metiche_weekly` are created at startup (`db/database.py:26-119`) but are dead. Being removed: #410 under epic #412. Heaven decided on 2026-12-14 to back the history up (#409), not migrate it.
- **Crudobot JSON files** (`bots/crudobot.py:128-130`): `crudo_job_costing.json` is read and never written. `crudo_narrative_data.json` and `crudo_estimate_history.json` are append logs rewritten whole. Being removed: #411 under epic #412.
- **Obi Juan memory** (`bots/obijuan.py:163-169`): `QUESTS`, `QUEST_NOTES` and `QUEST_UPDATES` are a fallback used when the Supabase client is `None` or a write returns no rows. `SITE_VISITS` (`:169`, written at `:801`) is never persisted.
- **Session dicts**, all lost on restart:
  - Chismebot's six `*_sessions` dicts, keyed by user id (`bots/chismebot.py:40-45`).
  - Crudobot's `receipt_parse_sessions`, keyed by (channel, author), expiring after `RECEIPT_SESSION_TTL` of 10 minutes (`bots/crudobot.py:43`, `:44`).
  - Metichebot's `active_time_sessions`, keyed by channel only (`bots/metichebot.py:160`), so two people in one channel share one session.
  - Metichebot's `mdice_waiting`, keyed by (channel, user), expiring after `MDICE_REASON_TTL` of 10 minutes (`:2497`, `:1447`).
- **`DATA_SERVICE_URL` push**: Metichebot posts raw time to `<DATA_SERVICE_URL>/tasks` (`bots/metichebot.py:1947`) and Crudobot reads it back (`bots/crudobot.py:134`, `:245`). With the variable unset both do nothing.

## How a person is identified

The same person is stored in several forms depending on the table. `DISCORD_USER_TO_PERSON` (`bots/metichebot.py:122`) maps four Discord ids to names; anyone else becomes `UNKNOWN:<id>` (`:132`).

| Form | Example | Where it is stored |
|---|---|---|
| Person name, or `UNKNOWN:<id>` | `Heaven`, `UNKNOWN:123` | `crudo_labor_entries.worker`, `metiche_ping_schedules.person`, `metiche_ping_preferences.user_id` (`:3659`), `metiche_important_items.person`, `metiche_reprogramming_logs.person`. The fallback session uses `Unassigned` (`:2564`). |
| Calendar key | `heaven`, `daniel`, `handley_man`, `unknown:<id>` | `daily_tasks.user_id` and `.calendar_key` (`:474-475`, `calendar_key_for_person`) |
| Lowercased person name | `heaven` | `metiche_routines.user_id` (`:1183`) |
| Discord id as text | `"123456789"` | `metiche_ping_schedules.user_id`, `metiche_reprogramming_logs.discord_user_id`, `material_events.discord_user_id`, Obi Juan `worker_id`, `author_id` and `obijuan_timecards.discord_user_id`, Vueltabot `*_discord_id` |
| Discord id as bigint | `123456789` | `obijuan_quests.accepted_by_user_id` (`bots/obijuan.py:715`) |
| Username from `str(ctx.author)` | `heaven#0` | `chisme_notes.created_by`, `chisme_leads.captured_by`, `metiche_weekly.discord_user`, `metiche_important_items.discord_user`, `metiche_wakeups.set_by` |
| Display name | `Daniel` | Obi Juan `worker_name` (payouts match on it, `bots/obijuan.py:370-384`), `accepted_by_name`, `author_name`, `owner_name`, `obijuan_timecards.person` |
| Hardcoded default `'Daniel'` | `Daniel` | `metiche_wakeups.person`, `chisme_active.active_owner` |
| `users.discord_user_id` | none | Groundwork, written by no bot |

## How a customer and a job are identified

| Concept | Key used | Where |
|---|---|---|
| Customer | `chisme_contacts.id` (uuid) | `chisme_*` tables, `crudo_projects.contact_id`, `metiche_project_tasks` |
| Customer | `customer_name` text | `obijuan_quests` |
| Customer | `customer` text | `obijuan_timecards` |
| Customer | none | Guardabot and Vueltabot keep no customer |
| Job | `crudo_projects.id` (uuid), the real job key | `crudo_project_tasks`, `crudo_labor_entries`, `crudo_material_transactions` |
| Job | `project_name` text | `metiche_project_tasks.project_name` |
| Job | `quest_id` slug | `obijuan_quests` |
| Job | `project` text | `obijuan_timecards` |
| Job | `job` text, never written | `material_events.job` |
| Job | blob | `metiche_weekly.jobs_json` |

## Clocks and timestamp columns

Each module has its own clock, so the same kind of column holds different kinds of time.

| Module and function | Kind | Columns it feeds |
|---|---|---|
| Chismebot `now_iso()` (`bots/chismebot.py:69`) | naive local | every `chisme_*` `updated_at`, `chisme_leads.captured_at` |
| Crudobot `now_iso()` (`bots/crudobot.py:150`) | naive local | `crudo_projects` started, completed, invoice sent, paid, follow-up and `updated_at`; `crudo_project_tasks.completed_at` |
| `db.database` `now_iso()` (`db/database.py:15`) | naive local, seconds | `metiche_weekly.ts` (a text column); `crudo_project_tasks.completed_at` when Metichebot completes a task |
| Metichebot `local_now()` (`bots/metichebot.py:105`) | aware `America/Chicago` | `crudo_labor_entries.started_at` and `ended_at`, `metiche_ping_schedules.next_ping_at`. It also feeds `timestamp without time zone` columns, which drop the offset: `metiche_wakeups.wake_time` and `sent_at`, `metiche_ping_schedules.updated_at`. |
| Guardabot `now_iso()` (`bots/guardabot.py:27`) | naive local | `inventory_items.updated_at`, `garage_zones.updated_at` (both without time zone). `material_events.ts` uses the database default. |
| Obi Juan `now_iso()` (`bots/obijuan.py:172`) | aware UTC | Obi Juan `created_at`/`updated_at` columns. Timecards use aware Chicago time (`:531`, `:564`). |
| `bots/clock.py` `today()` | Chicago date | `note_date`, `transaction_date` |
