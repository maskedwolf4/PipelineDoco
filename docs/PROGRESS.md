# PipelineDoco progress

Only the lead agent updates this file, after every pass, so a new session can continue from here. Keep it short: replace old state and move history to the log.

## Now

- **Phase:** 3
- **Branch:** `phase-3`, created from `main` after the owner merged phases 1 and 2
- **Wave:** the one full evaluation is running, with 22 of 37 cases saved. The agent's code is frozen at b8b4fee
- **Cases in progress and their agents:** none. A background command waits for Groq's daily token limit and goes on by itself at about 03:30 on 2026-12-30
- **Failed tries:** 0
- **Blocker:** Groq's limit of 200,000 tokens a day, which refills at about 8,300 an hour. P3-8 stays open, because the owner limited the phase to one full evaluation
- **Next step:** if the run is not going on, run `make eval-dev` again: it keeps the finished cases. Nobody edits agent code, `evaluation/`, `knowledge/` or `.env` before it is done. Then P3-7, the numbers with counts, the points that the verifier marked "can wait", final verdict

## Phases

| Phase | State | Verifier | Owner sign-off |
|---|---|---|---|
| 1. A pipeline you can break | Final, code at 8ce1f51 | FINAL, 2026-12-28, lowest score 9 | |
| 2. An agent that fixes one failure | Final, code at d3caa64 | FINAL, 2026-12-28, lowest score 8 | |
| 3. RAG, evals and guardrails | In progress | | |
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
- 2026-12-28, last hardening of phase 2: DuckDB and sqlglot read `//*` differently, which could hide a `drop table` in a patch. Both must agree now (d3caa64).
- 2026-12-28, second verification of phase 2: FINAL. Three renamed columns that no case uses were repaired live on the first attempt, identical to clean data. P2-7 is for the owner.
- 2026-12-29, phase 3 started from `main`. Phase 2 still passes. The owner limited the phase to one full evaluation.
- 2026-12-29, P3-3 and P3-4: pass (2157498). All 13 catalog entries work on the real data. The silent checks miss a change that keeps every day between half and double the usual value.
- 2026-12-29, P3-5 and P3-6: pass in the engineer's run (e21aacb). Each rule was switched off once to prove that the check is real.
- 2026-12-29, eval runner built (e0201a9), no numbers yet. Late files and short locks recover without a model call (74f0eb2).
- 2026-12-29, runbooks, invented incidents and retrieval questions drafted by a writer who did not see the fault catalog (f95bff4). They wait for the owner's review.
- 2026-12-29, P3-1 and P3-2: pass. 1,150 chunks from four sources. `hit_at_5` on 50 draft questions: dense 39, keyword 29, hybrid 38 of 50. Hybrid search is not better than dense search here, and nothing was tuned after seeing the scores.
- 2026-12-29, 34 live trial requests on 12 dev cases before the freeze: all ended correctly, 3 of them only after the sandbox had refused made-up values. Led to the honesty rule in the diagnosis (a319ac3) and the rule for removed columns (b8b4fee).
- 2026-12-29, eval rehearsal with fake replies: a patch could ruin a column that no mart uses. Every staging column is compared now (b4c0540).
- 2026-12-29, on b8b4fee: `make check` (1,241 tests), 32 live database tests, P3-1 to P3-6 and all blocking cases of phases 1 and 2 pass. The rehearsal passes too, after one outdated expectation was corrected (15b33cf).
- 2026-12-29, verification before the full run: GO. All P3-1 to P3-6 score 8 or 9. The run started at 22:12 and stopped twice, for the limit per minute and the limit per day.
