# PipelineDoco progress

Only the lead agent updates this file, after every pass, so a new session can continue from here. Keep it short: replace old state and move history to the log.

## Now

- **Phase:** 2
- **Branch:** `phase-2`, created from `phase-1`
- **Wave:** all built, last hardening before the second verification
- **Cases in progress and their agents:** data-engineer: the policy refuses new comments (P2-6 hardening)
- **Failed tries:** 0
- **Blocker:** none. The Groq key works since 2026-12-28 19:01
- **Next step:** final checks and second verification, then stop. The owner decides when phase 3 starts

## Phases

| Phase | State | Verifier | Owner sign-off |
|---|---|---|---|
| 1. A pipeline you can break | Final, code at 8ce1f51 | FINAL, 2026-12-28, lowest score 9 | |
| 2. An agent that fixes one failure | In progress | NOT FINAL, first pass on 2026-12-28 | |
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
- 2026-12-28, P2-1, P2-4 and P2-5: pass without a model. P2-5 first failed after P2-4, because its test write used a column that the fault renames.
- 2026-12-28, first verification of phase 2: 698 tests passed, and the verifier still got a pull request with an invented day of revenue. The sandbox compared only the numbers it expected.
- 2026-12-28, P2-2 and P2-3: pass with the live model, first attempt, one changed line each, about $0.0025 per repair.
- 2026-12-28, P2-6: failed in its first live run, because the model added a comment that the log asked for. Fixed by keeping log text away from the step that writes the patch, not by stronger wording.
