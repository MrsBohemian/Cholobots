# Database migrations

The schema of record is `supabase/migrations/`. This page is the workflow for changing it.

## 1. The rule

No schema edits in the Supabase dashboard or SQL editor, ever. Every change is a migration file committed in the PR with the code that needs it:

- `supabase migration new <name>` and write the SQL by hand, or
- change the local database through local Studio, then `supabase db diff -f <name>`.

Merged migration files are never edited, renamed or deleted; fix forward with a new one. Use the pinned CLI, 2.121.0 (`npx --yes supabase@2.121.0 ...` when it is not installed). File names are `<14-digit UTC timestamp>_<lowercase_snake>.sql`, and a new file's timestamp must be newer than every merged migration or `db push` skips it.

`scripts/supabase_migrations.py lint` enforces the naming and append-only rules; with `--base <git ref>` it also rejects edits, renames and deletions of migrations that already exist at the base.

## 2. What a migration must include

Everything the change needs, not only DDL: tables, columns, indexes, constraints, RLS (`enable row level security`, `create policy`), grants, views (`chisme_dashboard_contacts` is a view the dashboards update with the publishable key; a new view the dashboards read needs `with (security_invoker = true)` and grants narrowed to what the pages use, or it bypasses RLS, see bug #193), functions and triggers.

- Always write `ALTER TABLE ... ENABLE ROW LEVEL SECURITY` explicitly on every new table. The baseline dump contains `public.rls_auto_enable()` but not the event trigger that calls it, so tables created locally do not get RLS automatically while the hosted project probably does. Do not rely on it.
- Read `db diff` output before committing it: check that it captured policies, grants and view definitions, and add by hand what it missed.
- Objects outside `public` (auth, storage and so on) come from the local stack's defaults, not from the baseline.

## 3. Review checklist for a migration PR

- `python3 scripts/supabase_migrations.py lint --base origin/main` passes.
- `supabase db reset` replays every migration locally without error.
- New tables enable RLS explicitly (section 2).
- For a shared table (`crudo_projects`, `crudo_project_tasks`, `crudo_labor_entries`, `chisme_contacts`) or any table the dashboards read, the PR lists every reader (bots and `../Cholobots-Mobile` pages) and confirms they still work.
- A destructive change (drop, rename, type change) says how existing rows survive.
- A new constraint, or a column whose meaning changes, says how existing rows are backfilled or why none need it, and a test runs the backfill against rows of the old shape.
- No production data in the file.

## 4. Local loop

1. `supabase start` (Docker; see README "Quickstart").
2. `supabase migration new <name>`, write the SQL.
3. `supabase db reset` to replay the baseline plus your migration.
4. `supabase db diff --local` must print no changes.

## 5. Deploy workflow and the gate

`.github/workflows/supabase-db-push.yml` runs on a push to `main` that touches `supabase/migrations/**`, and on manual dispatch. Its `db-push` job lints the migrations, links the hosted project, runs `supabase db push --dry-run` and pipes the plan through `scripts/supabase_migrations.py check-push-plan`, then runs `supabase db push`. The guard fails the run when the plan would apply the baseline, which would replay the whole schema over production.

`.github/workflows/supabase-migrations-lint.yml` is the PR-side check. It runs on every `pull_request` (never `pull_request_target`, no path filter, no secrets) and runs `lint --base origin/<base>`, so editing, renaming or deleting a merged migration fails the PR. It runs the linter from the base branch, so a PR cannot weaken the check by editing the script alongside a migration; if the base has no linter yet, it falls back to the PR's copy with a warning. The workflow file itself is the PR's copy, so protect it and `scripts/supabase_migrations.py` with CODEOWNERS or required review, and make the check required in branch protection.

The push workflow is gated twice:

- The `db-push` job runs only when the repository variable `SUPABASE_DB_PUSH_ENABLED` is `true` and the ref is `main`; otherwise the `gate-closed` job records a notice. The variable exists and is `true`. Only Heaven, the repo owner, can change it (section 7).
- The job uses the protected `supabase-production` environment, with Jon as required reviewer. The environment does not yet limit deployments to `main` (its deployment branch policy is unset); the job condition `github.ref == 'refs/heads/main'` restricts the workflow in the meantime, and Heaven's Taiga task #397 adds the environment-level limit. Its secrets are environment secrets, never repository-wide. `SUPABASE_ACCESS_TOKEN` and `SUPABASE_PROJECT_REF` are required, and the link step fails fast without them. `SUPABASE_DB_PASSWORD` is optional and not set: Supabase CLI 2.121.0 links, dumps, repairs and pushes with the access token alone, through a temporary login role ("Initialising login role..."). When the secret is set, the link step passes it as `--password`. Every `supabase` command in the job reads stdin from `/dev/null`, so a missing password can never leave the runner waiting on a prompt.
- Runs queue (no cancel) so a push in flight is never interrupted.
- The workflow must never gain a `pull_request` or `pull_request_target` trigger: the repo is public and the job holds production credentials.

The hosted project has all three migrations applied: the baseline `20261109194905_remote_baseline.sql` (recorded with `supabase migration repair --status applied` after a no-drift check), `20261110020959_rehearsal_chisme_active_contact_id_idx.sql` (an index on `chisme_active.contact_id`) and `20261130203745_secure_chisme_dashboard_contacts_view.sql`; the last two were applied with `supabase db push` from a session Jon supervised. The workflow itself has never completed a run: its one approved run failed at the link step because it then required `SUPABASE_DB_PASSWORD`, which it no longer does.

A run with nothing pending is a no-op: the dry-run prints "Remote database is up to date.", `check-push-plan` exits 0 on it, and `supabase db push` writes nothing.

`SUPABASE_ACCESS_TOKEN` is a personal Supabase token with account-wide power. It lives only as an environment secret gated by Jon's approval.

## 6. Go-live checklist

Every step that touches the hosted project is run by an agent in a session Jon supervises, with his Supabase CLI login, and Jon gives an explicit go before each live write. Read-only steps (`migration list --linked`, `db dump --linked`, `db push --dry-run`) need no separate go; `migration repair`, `db push` and the workflow dispatch do. Agents never touch the hosted project outside such a session.

Done:

- The `supabase-production` environment exists with Jon as required reviewer, `SUPABASE_ACCESS_TOKEN` and `SUPABASE_PROJECT_REF`. No database password is needed (section 5).
- Drift check: a fresh `supabase db dump --linked --schema public` matched `20261109194905_remote_baseline.sql`.
- The hosted project records the baseline as applied, so the workflow's guard passes.
- The dry-run plan was confirmed, and the two later migrations are applied (section 5).
- `SUPABASE_DB_PUSH_ENABLED` is `true`.

Remaining:

1. After this PR merges, with Jon's go, dispatch `supabase-db-push` on `main` and Jon approves the environment run. Nothing is pending, so it exercises link, dry-run, guard and a no-op push without writing anything. If the link fails, the `SUPABASE_ACCESS_TOKEN` or `SUPABASE_PROJECT_REF` secret is bad and Heaven replaces it.
2. The next migration merged through a PR goes out through the workflow with Jon's approval, which proves the merge trigger. Verify with `supabase migration list --linked`.
3. Heaven limits the `supabase-production` environment's deployments to `main` (task #397).

## 7. Turning it off

Heaven deletes the variable or sets it to `false`. Jon rejects any in-flight run waiting for approval.
