# PipelineDoco progress

Only the lead agent updates this file, after every pass, so a new session can continue from here. Keep it short: replace old state and move history to the log.

## Now

- **Phase:** 1
- **Branch:** `phase-1`
- **Wave:** 2, faults and detector
- **Cases in progress and their agents:** P1-2 to P1-6. data-engineer 1: `faults/` and `cli/data.py`. data-engineer 2: `detector/` and `adapters/postgres.py`
- **Failed tries:** 0
- **Blocker:** none for phase 1. From phase 2 on, live cases need an LLM key, see `docs/OWNER_TODO.md`
- **Next step:** integrate wave 2, then run P1-2 to P1-6

## Phases

| Phase | State | Verifier | Owner sign-off |
|---|---|---|---|
| 1. A pipeline you can break | In progress | | |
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
