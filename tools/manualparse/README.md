# manualparse

Turns a PDF assembly manual into a punch list Heaven can read and correct, plus the manual's parts and hardware list for checking the kit. It reads the text layer of each page, looks at a page image only where the text runs out, writes a draft, and runs checks until they pass or the remaining problems are listed for her. The list is then pasted into `!crudoproject`.

Nothing here is written for one brand. An AI model works out each manual's layout as it goes, by driving deterministic tools; the tools never interpret a layout themselves, and the checks are code, so the model cannot get a part number past them that is not in the PDF. This is not RAG: each manual becomes one reviewed artifact, and the per-page JSON, rendered pages and run transcript are the durable store epic #63 will link tasks back to.

The tool never imports the bot, reads or writes no Supabase table, and is synchronous.

## Install

`make setup` installs the `manualparse` dependency group (`pypdfium2`, `pdfplumber`, `pydantic`, `pyyaml`) with everything else. The group is never exported to `requirements.txt`, so production does not carry it. Run commands as `uv run python -m tools.manualparse <command> ...`.

## Page numbers and times

Every page number in the tools, the draft and the task names is a 1-based PDF page index, what a PDF viewer shows, never the printed page code (printed codes can be out of order). Transcript timestamps are aware UTC (ISO strings).

## Subcommands

JSON goes to stdout. A usage or file error is one line on stderr and exit code 2.

| Command | What it does |
|---|---|
| `pages <pdf>` | page count, text characters and images per page, pages without a text layer |
| `text <pdf> --page N [--raw]` | the normalised text layer (kerning-split digit groups rejoined, `65 103` becomes `65103`); `--raw` is the reader's text |
| `words <pdf> --page N` | words with x/y positions, for pairing codes with quantities |
| `tables <pdf> --page N` | pdfplumber tables |
| `render <pdf> --page N --out FILE.png [--crop x0,y0,x1,y1] [--dpi 150]` | a PNG of the page or a crop (PDF points, origin top left) |
| `dump <pdf> --page N [--out DIR]` | writes `pNNN.json`, the per-page record (also the unit-test fixture format) |
| `check <pdf> <draft>` | the gate: part numbers present in the text of a cited page, per-step quantities against the parts table, every step citing a page, page coverage, step-number gaps. Exit 0 when no rule reports an error, 1 otherwise |
| `write <draft> --out DIR [--template FILE] [--pdf PDF]` | `punchlist.md` and `review.md`; with `--pdf` the check report goes into `review.md` |
| `export <punchlist.md>` | the task lines to paste, in chunks under Discord's limit |
| `compare <draft> <golden>` | scores a draft against a hand-made golden draft; a report, always exit 0 |
| `run <pdf> --out DIR` | unattended: a model drives the tools and submits a checked draft (a paid AI call) |

Drafts are `.json`, `.yaml` or `.yml`, one schema (`tools/manualparse/draft.py`): steps with label, title, task, `source_pages`, parts and hardware used, figures, cautions and crew hint; the parts and hardware table with `source_pages`; `open_questions`. Unknown fields are rejected. Hardware is copied as printed with quantities and left out of the per-step quantity check.

Example:

```bash
uv run python -m tools.manualparse pages manual.pdf
uv run python -m tools.manualparse text manual.pdf --page 6
uv run python -m tools.manualparse check manual.pdf out/draft.yaml
uv run python -m tools.manualparse write out/draft.yaml --out out --pdf manual.pdf
uv run python -m tools.manualparse export out/punchlist.md
```

Heaven's opening steps come first in `punchlist.md`, from `templates/shed_opening.txt` (override with `--template`). `punchlist.md` has one line per task in the format `parse_punch_list` accepts, plus the parts table. She deletes, renames or reorders lines; the edited file is what `export` reads.

## Interactive run

`.claude/skills/manual-punchlist/SKILL.md` drives the same subcommands from a Claude Code session, with the same draft schema and the same `check` gate.

## Unattended run

```bash
uv run python -m tools.manualparse run manual.pdf --out manualparse-out/lchp108 [--max-turns N] [--max-tokens N] [--template FILE]
```

Settings come from `.env` (loaded inside the command, `override=True`, as `config.py` does) or the environment:

- `AI_MANUAL_MODEL`: the model, which must support tool calling and image input. It falls back to `AI_MODEL`, but do not rely on that (its default `gpt-5-mini` has been shut down); the pilot uses `anthropic/claude-sonnet-5.5`.
- `AI_BASE_URL`: `https://openrouter.ai/api/v1` for the pilot. `AI_API_KEY`: the key.

The loop is a Chat Completions tool-calling loop with a turn limit (`--max-turns`, default 40) and a token budget (`--max-tokens`, default 2,000,000). `submit` is accepted only after `check` ran on the same draft. A tool exception or invalid tool arguments become an error tool result the model can retry, never a crash. Tool messages carry text only: `render` returns a short text result, followed by a `user` message holding the image.

Every request caps its output at 8,000 tokens per turn (separate from the `--max-tokens` run budget): `max_tokens` on OpenRouter, `max_completion_tokens` elsewhere, since OpenAI rejects `max_tokens` for its reasoning models. Without the cap OpenRouter prices the request at the model's full output limit, and an account whose balance can't cover that rejects Sonnet and lets the cheaper fallback answer. When a reply comes from a model other than the requested one (a dated snapshot of it, such as `gpt-5-mini-2025-08-07` for `gpt-5-mini`, counts as the same model), the run prints one warning line on stderr naming both, and the Run section of `review.md` says which model answered on how many turns.

When the base URL host is `openrouter.ai`, each request also carries `models: ["openai/gpt-6.1-terra"]` (automatic fallback), `provider: {order: ["anthropic", "google-vertex"], allow_fallbacks: true, require_parameters: true, data_collection: "deny"}` (only providers that honour the tool and image parameters, and no prompt retention) and `usage: {include: true}` (cost in the response). Elsewhere these fields, and the `cache_control` breakpoint, are left out, since OpenAI rejects unknown parameters; the run says so on stderr. Prompt caching (`cache_control` on the system prompt, which caches the tool schemas ahead of it, sent only to OpenRouter) is required for the cost below.

Cost: about 30 turns and roughly $0.90 a manual with caching, about $3 without. `usage.json` records the real figure.

Exit codes: `0` submitted, `2` stopped by a limit with a draft, `3` stopped with no draft, `2` also for a usage or file error. A run stopped early still writes what it has, and `review.md` says why it stopped.

### Output directory

```
<out>/
  pages/            durable per-page store: pNNN.json records, PNG renders, manifest.json (PDF hash)
  tool-results/     every tool result, numbered
  transcript.jsonl  every message, timestamped (aware UTC)
  draft.json        the last draft
  check.json        the check report for it
  usage.json        model, tokens, cached tokens, cost, per turn
  punchlist.md      what Heaven reviews
  review.md         what the checks were not sure about
```

Tool results are cached by PDF hash, page and arguments, so a rerun into the same `--out` is cheap; a different PDF in an existing `--out` is refused. The default suggestion `manualparse-out/` is git-ignored. Never commit a manufacturer PDF (the manuals are copyrighted and live outside the repo), a rendered page image or an output directory.

## Live evaluation (by hand, never in CI)

No AI call runs in the automatic checks; the loop is tested with a fake model. The live runs are paid, so Jon runs them with an OpenRouter key in `.env`. Record the results on Taiga task #455.

1. **LCHP108** (the pilot's shed): `uv run python -m tools.manualparse run <lchp108.pdf> --out manualparse-out/lchp108`, then `uv run python -m tools.manualparse compare manualparse-out/lchp108/draft.json tests/fixtures/manualparse/lchp108/golden.json`. Expect 12 manual steps with the golden's page ranges, 30 part entries and 15 hardware entries with correct quantities, and `check` passing or only `open_questions` left. The golden follows the PDF: parts are printed as 10 entries on PDF page 6 and 20 on page 7, hardware as 15 entries on page 6. The story's "Done when" line says 20 parts and 13 hardware items; that does not match the printed list, so Jon confirms which number he means.
2. **Smoke manuals** CLG108, LW108 and VD86: the downloads are hash-named, so identify each with `text <pdf> --page 1`. Run `run` on each. Expected: no crash, and `review.md` lists what the checks found. There is no golden for these.
3. Record per run: exit code, turns, cost from `usage.json`, the `compare` summary for LCHP108, and the `review.md` findings for all four.
4. Hand the reviewed `punchlist.md` to Heaven, then paste `export` output into `!crudoproject` in the test Discord server (the #398 rehearsal).

## After the pilot

A `load` command that writes rows to `crudo_project_tasks` is not built. If added, it must refuse a non-local `SUPABASE_URL` unless `--hosted` is passed (CLAUDE.md, story #178). `estimated_minutes` and a model bake-off are also left until after the pilot.
