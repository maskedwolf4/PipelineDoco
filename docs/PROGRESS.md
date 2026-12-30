# PipelineDoco progress

Only the lead agent updates this file, after every pass, so a new session can continue from here. Keep it short: replace old state and move history to the log.

## Now

- **Phase:** 3, 4 and 5 together (D43)
- **Branch:** `gcp`, created from `main` on 2026-12-30. The owner merged phases 3 to 5 into `main` and pushed it at f996dbe
- **Now:** the cloud part moved from AWS to Google Cloud (D52). The owner wants to deploy on 2026-12-31, with `docs/DEPLOY.md`. Open before a public demo: a login page for Supabase
- **Wave:** parts A to D of the list below are done. All results are dev set only
- **Blocker:** none
- **Next step:** the owner hands over new cases. They are fixed together with the verifier's findings below. After any change to the agent, both selected reports are outdated, and phases 4 and 5 need their checks and the verifier again
- **Failed tries:** 0
- **Verifier's findings to fix,** together with the owner's new cases:
  1. `triage.choose`: when the champion says `escalate` but is unsure, and the language model fails too, the result is `fix`. It should stay `escalate`
  2. Done on `gcp`: `checks.yml` lacked `src/pipelinedoco/drift`
  3. `web/app/evals/page.tsx`: shows "100%" for 5 of 5 without the "too few" sentence for the selected set
  4. `triage-eval report` does not carry the warning of D48. The file is frozen, so changing it means scoring again
- **Failed tries:** 0

### On "continue": what to do, in this order

**A. All code, with `LLM_MODE=mock`**

1. `systemctl --user start docker-desktop`, then `make up`. Do not repeat checks that passed: on the agent code of b8b4fee, `make check`, the live
   database tests, the rehearsal, P3-1 to P3-6 and all blocking cases of phases 1 and 2 passed on 2026-12-29.
2. `docs/plans/phase-4.md`: wave 0, then Brief A (clean-ups of phase 3 and two lessons), B with C, D, E with F.
   Start with the three commands under "Not measured", because they can change the plan. In `.env`, empty `MLFLOW_TRACKING_URI`.
3. Branch `phase-5`, then `docs/plans/phase-5.md`: waves 0 to 4. Start its large downloads early, in the background.
4. Section 5 of `docs/plans/phase-4.md`: the checks without a model. Then the code is frozen.

**B. Stop and tell the owner: "All code is done. You can put in the new Groq key now."** Wait for the answer. Then test the key without
printing it. As far as known, Groq counts its limits for each organization, so a second key of the same account shares the same limit.

**C. Everything that needs the model, once, in the order of section 5 of `docs/plans/phase-4.md`.** The budget for one day is in its section 4:
about 71 requests and 186,000 of 200,000 tokens. Tell the owner before it starts. If the daily limit stops a run, the same command goes on later.

**D. verifier, then the report:** what is final, what is "built, not final", and every number with its count.

**Rules from the owner for this work**

- Local address only. Never deploy, push, or run `terraform apply` or `destroy`.
- No long test runs. The selected cases (D44) do not change after a result is seen, and a small set is never called the full result.
- Keep the to-do list and this file up to date after each step.
- At 95% of the Claude 5-hour limit: save, commit, write here what is open, and pause.

**What stays open whatever happens:** P3-7 (37 cases) and P3-8 (dev split), so phase 3 stays "built, not final". The 22 saved cases in
`.doco/saved-eval/` belong to the phase 3 code and are never mixed with new results. The steps at the end of `docs/plans/phase-3.md` finish that run on the branch
`phase-3`, if the owner ever wants it.

## Phases

| Phase | State | Verifier | Owner sign-off |
|---|---|---|---|
| 1. A pipeline you can break | Final, code at 8ce1f51 | FINAL, 2026-12-28, lowest score 9 | |
| 2. An agent that fixes one failure | Final, code at d3caa64 | FINAL, 2026-12-28, lowest score 8 | |
| 3. RAG, evals and guardrails | Built, NOT FINAL: P3-7 has 22 of 37 cases, P3-8 is open | GO for the full run, 2026-12-29 | |
| 4. Fine-tuning and MLOps | Final, code at 1c882a6. Each blocking case was run on its own, not in one `make phase-check PHASE=4`, to save Groq tokens | FINAL, 2026-12-30, lowest score 8 | |
| 5. Ship it | Final for the local address, code at 1c882a6. Never deployed. Each case was run on its own, not in one `make phase-check PHASE=5` | FINAL on the condition that P5-2 passes, 2026-12-30, lowest blocking score 8. P5-2 passed at 10:54 | |

## Eval rounds

Record every round, including the ones that did not help. Always write counts.

| Date | Commit | Split | Variant | Fix rate | Wrong-fix rate | Cost per incident | What changed |
|---|---|---|---|---|---|---|---|
| 2026-12-30 | 1c882a6 | selected, 13 dev cases | rag | 5 of 5 | 0 of 5 | $0.0016 | First run on the combined code. Triage 12 of 12, silent errors 3 of 3, false alarms 0 of 1. Too small for a rate. 6 of the 13 cases also ran on 2026-12-29. See D36 |
| 2026-12-30 | 0920377, same agent code | selected, 13 dev cases | no-rag | 5 of 5 | 0 of 5 | $0.0017 | Only the documents were left out. All counts are the same. F02-3 needed 2 attempts instead of 1 |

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
- 2026-12-29, the owner postponed the rest of the evaluation until after phase 4. So far, dev set only and not a full report: 17 of 20 repair cases correct, no wrong pull request, 3 escalated.
- 2026-12-29, the owner combined phases 3, 4 and 5: all code first, then one selected evaluation (D43, D44). Plans for phases 4 and 5 written.
- 2026-12-30, phase 3 clean-ups: a second attempt now learns why the last patch was refused, and the split `selected` exists (1d579e0).
- 2026-12-30, triage models, scoring, training code and the champion in the agent (412f0dd, b195c1e). No scores yet.
- 2026-12-30, phase 5 foundation: job store, healing steps, and a budget lock that a test with two processes proves (bfff033). Closes D30.
- 2026-12-30, P4-1: 1,054 examples from five public projects and taxi, no leakage by our rule. Two of the three test splits are weaker than they look (D48).
- 2026-12-30, both local triage models trained (14 min) and scored once on the frozen protocol 20534d43cf992bce. Correct on seen / unseen project / unseen fault types: fine-tuned 40 of 40, 39 of 39, 30 of 40; TF-IDF 37, 35, 21; fixed rules 36, 35, 20. Trust only the last column (D48). There the fine-tuned model says `fix` for 8 of 20 incidents that a person should see.
- 2026-12-30, the fine-tuned model is the provisional champion, version 1. The language model has no score yet, so P4-2 and P4-3 stay red.
- 2026-12-30, dashboard: 17 browser tests pass in the engineer's run, all with faked API replies.
- 2026-12-30, API, worker, login, events (a573180), mock mode only: 50 jobs, one worker killed, none lost. P5-2 and P5-5 need the live model.
- 2026-12-30, P4-5 and P4-6 pass (9f749f8). The newest 50 real incidents raise the alarm, as expected: they are all taxi data.
- 2026-12-30, `tests/test_eval_live.py` was red because its copied project has no champion, so the triage step asked the model once more. The test fixes the choice now.
- 2026-12-30, P5-6, P5-7 and P5-8 pass. The dashboard was also tried by hand with the real API and worker: a late file recovered live, a renamed column went to a person (mock replies).
- 2026-12-30, checks without a model on 18ae082: `make check` exit 0 with 1,391 tests, 48 live database tests, 5 worker crash tests, all blocking cases of phase 1, P2-1, P2-4, P2-5 and P3-1 to P3-6. P3-7 and P3-8 fail, as agreed (D43).
- 2026-12-30, found by those checks and fixed: `doco` loaded the model library at every start, the drift folder was missing from the agent paths, and one rehearsal test did not know that saved reports hide the user name.
- 2026-12-30, the language model scored on the frozen triage test: 27 of 40, 28 of 39, 17 of 40. The fine-tuned model is the final champion (1c882a6). P4-2, P4-3 and P4-4 pass.
- 2026-12-30, live: P2-2, P2-3, P2-6 and P4-7 pass on the first try. P5-5 passes without a model call.
- 2026-12-30, verification: phase 4 FINAL, phase 5 FINAL once P5-2 passes. The verifier's attacks on logins, other users' incidents, `/metrics` and secrets all failed. Four findings can wait and are listed above.
- 2026-12-30, P5-2 passes live, so the verifier's condition for phase 5 is met.
- 2026-12-30, selected evaluation without documents: same counts as with them. 13 cases show no effect of the knowledge base, neither that it helps nor that it does not. F02-3 failed on 2026-12-29 and is repaired in both runs now, without documents on the second attempt.
- 2026-12-30, the owner merged phase 5 into `main` and changed the cloud from AWS to Google Cloud. P5-7 passes again, and 6 Terraform tests with a fake provider. Both Docker images build for the first time. The four containers worked together on the laptop with mock replies. Nothing is deployed.
