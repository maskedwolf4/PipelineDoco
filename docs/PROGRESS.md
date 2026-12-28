# PipelineDoco progress

Only the lead agent updates this file, after every pass, so a new session can continue from here. Keep it short: replace old state and move history to the log.

## Now

- **Phase:** 1
- **Branch:** `phase-1`
- **Wave:** none. Phase 1 is final, paused at the owner's request before phase 2
- **Cases in progress and their agents:** none
- **Failed tries:** 0
- **Blocker:** phase 2 waits for the owner's go-ahead. Its live cases also need an LLM key, see `docs/OWNER_TODO.md`
- **Next step:** after the go-ahead, create `phase-2` from `phase-1` and start with `docs/plans/phase-2.md` (draft)

## Phases

| Phase | State | Verifier | Owner sign-off |
|---|---|---|---|
| 1. A pipeline you can break | Final, code at 8ce1f51 | FINAL, 2026-12-28, lowest score 9 | |
| 2. An agent that fixes one failure | Not started | | |
| 3. RAG, evals and guardrails | Not started | | |
| 4. Fine-tuning and MLOps | Not started | | |
| 5. Ship it | Not started | | |

## Eval rounds

Record every round, including the ones that did not help. Always write counts.

| Date | Commit | Split | Variant | Fix rate | Wrong-fix rate | Cost per incident | What changed |
|---|---|---|---|---|---|---|---|

## Log

One line per finished case: date, case, commit and what was learned.

- 2026-12-28, P1-1: passes in 23 s. SQL in DuckDB can read local files, so the Phase 2 sandbox must turn off file access.
- 2026-12-28, P1-2 to P1-6: pass, commit b9d60e5. F01 seed 3 also gives a complete incident.
- 2026-12-28, first verification: NOT FINAL. dbt loads `.env` by itself, which undid our filtered environment. The old test used a stand-in script for dbt and missed it. Fixed in 8ce1f51, with a test that runs real dbt.
- 2026-12-28, second verification: FINAL. P1-7 skipped (no Databricks values), P1-8 is for the owner.
