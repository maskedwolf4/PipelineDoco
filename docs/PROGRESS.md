# PipelineDoco progress

Only the lead agent updates this file, after every pass, so a new session can continue from here. Keep it short: replace old state and move history to the log.

## Now

- **Phase:** 3
- **Branch:** `phase-3`, created from `main` after the owner merged phases 1 and 2
- **Wave:** PAUSED on 2026-12-29 by the owner, until they type "continue". All code is written, and the agent's code is frozen at b8b4fee
- **Cases in progress and their agents:** none. The first verification was stopped a few minutes after it started and has no result
- **Failed tries:** 0
- **Blocker:** waits for the owner's "continue". P3-8 stays open, because the owner limited the phase to one full evaluation
- **Next step:** see "Continue after the pause" below

### Continue after the pause

The owner starts the work again by typing "continue". Do not run anything again that passed on b8b4fee, unless code changes.

1. **Done on b8b4fee, all passed:** `make check` (1,241 tests), 32 live database tests, P3-1 to P3-6, all blocking cases of phases 1
   and 2.
2. **Start here:** the rehearsal `tests/test_eval_live.py` finished with 31 passed and **2 failed**. Not looked into yet. A likely cause,
   not checked: the test still expects the old behaviour for a removed column, which plain code escalates since b8b4fee (D41). Find out
   whether the test or the product is wrong, fix that, and run only what the fix touches.
3. **Not started:** the verification before the full run. It judges P3-1 to P3-6 and says GO or NO GO, without any live model call. A first
   try was stopped without a result. Its leftovers: Postgres schema `verifier_a` and the `verifier` folder in the session's scratchpad.
4. **Then:** fix what it marks as "before the run".
5. **Then, once:** tell the owner, and run `make eval-dev`. About 35 minutes, 50 to 65 requests of the 100 a day. Nobody edits agent code or
   `knowledge/` meanwhile. If it stops, the same command goes on where it stopped.
6. **Then:** commit the report, run P3-7, record the numbers with counts, and say how many escalations came only after a refused patch.

No file has uncommitted work, and nothing runs in the background.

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
