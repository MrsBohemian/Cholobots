---
name: fix-single-bug
description: Fix a single bug from Taiga on its own branch off upstream/main (or a given base branch), opening a draft PR at branch creation and marking it ready at the end. Used by the fully-fix-bugs orchestrator.
argument-hint: "<bug-ref> [<base-branch>] [--mark-done-on-merge]"
allowed-tools:
  - mcp__taiga-py__*
  - Bash(python -m py_compile *)
  - Bash(python -m pytest *)
  - Bash(ruff *)
  - Bash(git *)
  - Bash(find *)
  - Bash(xargs grep *)
  - Bash(env -u GH_TOKEN gh *)
  - Bash(scripts/codex-review-pr.sh *)
  - Bash(scripts/supabase-local.sh *)
  - Read(//tmp/**)
  - Read
  - Edit
  - Write
  - Grep
  - Glob
  - WebFetch(https://github.com/*)
  - WebFetch(https://raw.githubusercontent.com/*)
  - WebFetch(https://discordpy.readthedocs.io/*)
  - WebFetch(https://supabase.com/docs/*)
  - WebFetch(https://pypi.org/*)
---

# Fix Single Bug $ARGUMENTS

Fix a single bug on its own branch off `upstream/<base>` (`main` unless a base is given), with TDD where the code is testable, and open a **draft** PR inside Heaven's repo (`MrsBohemian/Cholobots`) as soon as the branch exists, push every commit, and mark the PR ready when the fix is verified (procedure: [`../shared/early-draft-pr.md`](../shared/early-draft-pr.md)). This skill is used by the `fully-fix-bugs` orchestrator. It sets the Taiga issue to `In progress` while fixing and to `Ready for review` once the PR is ready; the orchestrator does the rest (monitoring, remediation, assignment, escalation) after PR monitoring.

Repo facts: branches are pushed to `upstream` (`MrsBohemian/Cholobots`) and PRs open inside it; `origin` is only a mirror. The shell's `GH_TOKEN` cannot see that repo, so every `gh` call is `env -u GH_TOKEN gh ... --repo MrsBohemian/Cholobots`. Taiga names are in `.claude/skills/shared/taiga-project.md`.

## Step 1: Parse argument and fetch bug details

1. Parse `$ARGUMENTS`. First remove the token `--mark-done-on-merge` wherever it appears: it is a flag, so note it, since only then may Step 6 label the PR to close the bug on merge. `/fully-fix-bugs` passes it; overseer and manual runs do not. Of the tokens that remain, the first is `<bug-ref>` (e.g., `12`) and the second, if any, is `<base>`, the branch to build on; a third remaining token is an argument error: report it and stop. Without a base token, `<base>` is `main`. The overseer's sprint mode passes a base for a bug stacked on an unmerged story (`overseer/batch-loop.md`, Base selection). Use `<bug-ref>` alone, never the raw arguments, in every Taiga call (`scripts/taiga-story.sh` reads a second positional as the project id). Examples: `12` is ref 12 on `main`; `12 feature/40-x --mark-done-on-merge` and `12 --mark-done-on-merge feature/40-x` are ref 12 on `feature/40-x` with the flag.
2. Fetch the issue: `get_issue(project=39, ref=<bug-ref>)`. Note the `subject`, tags and status.
3. If the issue is already `Closed` or `Rejected`, inform the caller and stop.

## Step 2: Setup branch

Work in the current checkout, which is a git worktree when the orchestrator spawned you (`.claude/worktrees/bug-<ref>`). When nothing created one (an overseer spawn or a manual run in the main checkout), create it first and work only there: `git fetch upstream +<base>:refs/remotes/upstream/<base> && git worktree add -b fix/<bug-ref>-<short-slug> <main checkout>/.claude/worktrees/bug-<bug-ref> upstream/<base>` (skip the add when that worktree already exists, and on a resume with a remote `fix/<bug-ref>-*` branch add the worktree on that branch instead, `git worktree add <path> <b>` after fetching it, with no base fetch). Only when you created the worktree here, start its own local Supabase stack as its own Bash call (`scripts/supabase-local.sh start <main checkout>/.claude/worktrees/bug-<bug-ref> >/dev/null`; non-zero is a warning, not a stop) and report it in Step 7 so the caller stops it; a worktree the orchestrator created already has its stack, which the orchestrator stops. Never `cd` to the main checkout, check out other branches, `git reset --hard` or `git stash` (the stash is shared across worktrees).

1. `git fetch upstream`, then decide whether this is a resume: `git ls-remote --heads upstream 'fix/<bug-ref>-*'` or a current branch `fix/<bug-ref>-*`. A resume does not need `<base>` to exist any more (a parent's branch is usually deleted once it merges), so skip the base fetch on a resume when the branch has an open PR; that PR carries the base (step 4 checks it). A resume branch (one that existed before this run: a remote `fix/<bug-ref>-*` head, or a local branch you did not just create in the worktree setup above; a branch the setup created fresh from `upstream/<base>` is a descendant of it by construction and skips this check) with **no open PR** (a failed draft creation, a closed PR) carries no such proof, and the base may differ from the one it was cut from (often `main`): when `<base>` is not `main`, fetch it (`git fetch upstream +<base>:refs/remotes/upstream/<base>`) and require `git merge-base --is-ancestor upstream/<base> <tip>`, where `<tip>` is `upstream/<b>` for a remote branch and the local branch name for a local-only one; when the fetch fails or the check does not pass, never reuse the branch silently. Set the issue `Blocked` with the `escalation-needed` tag, assign it to `"Jon Roberts"`, report the branch, `<base>` and the failed check, and stop (rebasing or deleting the branch is Jon's call). Only when creating a new branch, `git fetch upstream +<base>:refs/remotes/upstream/<base>` (the explicit refspec creates the remote-tracking ref even in a single-branch clone). If that fetch fails because `<base>` is missing on `upstream`, handle it like a draft-push failure: set the issue `Blocked` with the `escalation-needed` tag, assign it to `"Jon Roberts"`, report the stderr and stop, before any investigation.
2. If the current branch is already `fix/<bug-ref>-*`, keep it (resume). If a remote `fix/<bug-ref>-*` branch exists, resume it as `early-draft-pr.md` describes (fetch and switch to it; no base needed). Otherwise the tree must be clean; create the branch from the fetched upstream tip: `git switch -c fix/<bug-ref>-<short-slug> upstream/<base>`. Slug from the issue subject (lowercase, hyphens, 3-4 words max).
3. Set the issue to `In progress`: `update_issue(project=39, ref=<bug-ref>, status="In progress")`
4. Open (or resume) the draft PR following **Open or resume the draft** in `early-draft-pr.md`. When that procedure reuses an open PR, compare its `baseRefName` (`env -u GH_TOKEN gh pr view <n> --repo MrsBohemian/Cholobots --json baseRefName`) with `<base>`: a mismatch (for example a standalone run's PR on `main` while the caller supplied a feature branch, or the reverse after a retarget) is never silently reused and never retargeted from here, because that could let the bug bypass its parent; set the issue `Blocked` with the `escalation-needed` tag, assign it to `"Jon Roberts"`, report both bases and stop. Title: title `fix(#<ref>): <bug subject>`, base `<base>`, and `--label mark-done-on-merge` iff Step 1 saw `--mark-done-on-merge` **and** the bug's plan says `**Closes on merge:** eligible` (a missing line counts as not eligible; see [`../shared/merge-side-effects.md`](../shared/merge-side-effects.md); if the repo rejects the label, open the draft without it and say so in the report). On a base other than `main`, `taiga-sync` acts on the label only when the PR is merged into `main`, i.e. after `/merge-train` retargets it once its base lands; merged into the base branch, it is skipped and the bug closes on evidence. If the push or `gh pr create` fails, set the issue `Blocked` with the `escalation-needed` tag (`update_issue(project=39, ref=<bug-ref>, status="Blocked", tags=[<existing...>, "escalation-needed"])`), assign it to `"Jon Roberts"` (`assign_item`), report the error text and stop, before any investigation.

## Step 3: Investigate and fix

**If the fix changes Discord reply UX** (prompts, embeds, persona voice), keep the bot's Spanglish persona voice and follow the reply patterns already in that module. If a command is added or renamed, update that bot's `!<name>` help text. There is no `docs/design-system.md`.

**IMPORTANT: If the bug description contains a detailed implementation plan (root cause, specific files, specific changes), skip investigation entirely.** Read only the files listed in the plan, then go straight to implementation. Do NOT launch exploratory agents or re-investigate what the plan already explains.

If there is **no** implementation plan, follow the systematic debugging process:

1. **Root cause investigation**: read error messages, reproduce the issue, check recent changes
2. **Pattern analysis**: find working examples, compare against references, identify differences
3. **Hypothesis and testing**: form a single hypothesis, test minimally, verify before continuing

Keep the root `CLAUDE.md` gotchas in mind: several `on_message` listeners consume replies, in-memory sessions never expire, the Supabase client is synchronous, the attachment gate whitelists commands, and rows the bug already wrote may need repair.

## Step 4: Implement with tests

Every commit made here (a failing regression test, the fix) is followed by **Push after every commit** in `early-draft-pr.md`.

Follow [docs/testing-workflow.md](../../../docs/testing-workflow.md) and [docs/testing-conventions.md](../../../docs/testing-conventions.md). Cholobots has no test suite today (story #34), so choose per fix:

- **Testable code** (pure helpers, parsers, money and time functions) and a `tests/` suite exists: TDD. The regression test must specifically cover the bug scenario.
  1. Write a failing test that reproduces the bug
  2. Run it to confirm it fails as expected
  3. Fix the bug with the smallest reasonable change
  4. Run it to confirm the fix works
  5. Refactor if needed while keeping tests green

  Never import `cholobots.py` in a test (it calls `bot.run()` at module level). Bot modules create Supabase clients at import, so tests set dummy env vars first.
- **Command handlers that need a live bot or Supabase, or no suite yet**: make the smallest fix, then write numbered manual test steps (command to run, expected reply, the bug scenario first) and post them on the Taiga issue with `add_comment(project=39, ref=<bug-ref>, text=..., entity_type="issue")`. They are run in the test Discord server (story #31) or against the dashboards with the Chrome DevTools MCP. Record "no test suite yet (#34)" when that is the reason.

Never run `python cholobots.py` from this skill.

## Step 5: Verify

Run, as foreground Bash calls (never `run_in_background`, `Monitor`, or end your turn waiting for a task notification: this runs headless, so there is no next turn and the run dies with you):

1. `python -m py_compile cholobots.py config.py db/database.py bots/*.py` (mandatory before every commit)
2. `python -m pytest -q` if `tests/` holds a suite, else record "no test suite yet (#34)"
3. `ruff check .` if ruff is configured (story #33), else skip
4. `make typecheck` (ty, #203); fix every diagnostic, there is no baseline

Fix every failure, then re-run.
- **If you believe a failure is unrelated to your changes**, you MUST follow the Test Failure Triage Protocol in `.claude/skills/shared/test-failure-triage.md` before dismissing it.

## Step 6: Commit, push, mark the PR ready

1. Commit the changes with a descriptive message:
   ```
   git commit -m "fix(#<ref>): <description of what was fixed>

   Co-Authored-By: <your session's model> <noreply@anthropic.com>"
   ```
   Use your own session's attribution trailer, see `.claude/skills/shared/commit-attribution.md`.
2. Fix any failures, re-run, and re-commit.
3. Push the branch (**Push after every commit**): `git push upstream HEAD`.
4. Extract bug context from the issue details fetched in Step 1.2:
   a. **Bug description excerpt**: the first paragraph of the issue description (or the first 2-3 sentences). If the description has a `## Steps to Reproduce` or similar section, extract that separately. Keep the excerpt under ~400 characters.
   b. **Root cause**: the root cause from the implementation plan if present, otherwise one sentence from your investigation.
   c. **Reproduction steps**: brief reproduction steps from the bug description if present. Omit this subsection if not available.
5. Write the body below to a file and mark the draft ready following **Mark ready** in `early-draft-pr.md` (`gh pr edit --body-file`, `gh pr ready`, confirm `isDraft` is `false`). No `--reviewer`. The label was decided when the draft opened (Step 2.4). A branch that has no PR yet (a manual run on an older branch) takes the non-draft fallback, section 6 of that file, with `gh pr create --base <base> --head <branch> --title "fix(#<ref>): <bug subject>" --body-file <body> [--label mark-done-on-merge]` under the same label rule.
   - Body format:
     ```
     Fixes bug [#<ref>](https://backlog.growthgarage.org/project/cholo-bots/issue/<ref>)

     ## Bug context

     **[#<ref>](https://backlog.growthgarage.org/project/cholo-bots/issue/<ref>): <subject>**

     <Bug description excerpt from Taiga: first paragraph or 2-3 sentences>

     **Root cause:** <one-sentence root cause from implementation plan or investigation>

     **Reproduction:** <brief reproduction steps from bug description. If not available, DELETE THIS ENTIRE LINE FROM THE PR BODY>

     ## Fix summary

     <what was changed and why>

     ## Regression tests

     <list of regression tests added, or "Manual test steps posted on the Taiga issue (no automated suite for this code yet)">

     🤖 Generated with [Claude Code](https://claude.com/claude-code)
     ```

   Never include empty subsections. If reproduction steps are not available in the bug description, omit the **Reproduction:** line entirely.
6. Mark the issue ready for review: `update_issue(project=39, ref=<ref>, status="Ready for review")`.
7. Add the PR link to the Taiga bug as a comment:
   `add_comment(project=39, ref=<ref>, text="PR: https://github.com/MrsBohemian/Cholobots/pull/<pr_number>", entity_type="issue")`
8. Run the Codex review on the now-ready PR following `.claude/skills/shared/codex-review.md`. A review failure is reported, not fatal; continue with the remaining steps.

## Step 7: Report

Return:
- Which bug was fixed (subject and ref)
- Root cause (one sentence)
- What regression tests were added, or where the manual test steps were posted
- PR number and URL, the branch name, and the base branch the PR targets
- The Supabase stack you started in Step 2 (the worktree path), or "none started", so the caller can run `scripts/supabase-local.sh stop <worktree>` when it removes the worktree
- Codex review result (the `REVIEW_POSTED`/`REVIEW_SKIPPED` line)
- Check results (py_compile, and pytest/ruff pass/fail or "not configured")
- Merge side effects: whether the PR carries `mark-done-on-merge`, and why

**Do NOT close the issue or set `Ready for test`.** The orchestrator handles assignment (`"Jon Roberts"`) and escalation (`Blocked` + `escalation-needed`) after PR monitoring confirms stability. The bug moves to `Closed` on merge: taiga-sync does it when the PR carries `mark-done-on-merge`, otherwise Jon (or the overseer's close-on-evidence rule) does.
