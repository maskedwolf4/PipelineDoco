# PipelineDoco: multi-agent loop prompts

One prompt per phase. The main session is the lead. It hands work to the specialists in `.claude/agents/`, checks what comes back and repeats until the phase is final or a stop rule applies.

```text
            ┌───────────── next wave ──────────────┐
            ▼                                      │
lead ─► planner ─► test-writer ─► specialists ─► lead checks ─► verifier ─► FINAL
                                       ▲              │              │
                                       └── fix, max 3 ┘◄─ NOT FINAL ─┘
```

**How to use one**

1. Finish the owner tasks at the top of the phase file.
2. Start a new Claude Code session on the branch `phase-<n>`.
3. Paste the whole block, including `/goal`.
4. When it stops, read the diff, do the manual cases and merge the branch yourself.

`/goal` keeps Claude working until a separate small model agrees that the exit condition is met. That model reads only the main conversation, so the lead must print the proof there. To go one case at a time instead, type `/phase 1`.

A wave is a group of cases built together. **"A + B"** means two agents work in parallel. **"A, then B"** means one after the other.

---

## Phase 1: A pipeline you can break

```text
/goal PipelineDoco Phase 1 is final, as defined under EXIT.

You are the lead. Follow the team loop, brief format and parallel rules in CLAUDE.md.

READ FIRST
docs/PROGRESS.md, docs/phases/phase-1.md, and ARCHITECTURE.md sections 4 to 7.

START
Run `make phase-check PHASE=1` and print the table. On an empty repository every case fails. That is expected.

WAVES
0. Lead: project setup, folder layout and core/contracts.py (Run, SchemaSnapshot, Metric, Incident, Fault).
   Then platform-engineer: docker-compose.yml with Postgres.
1. data-engineer: data loader, dbt models and tests, `doco reset` and `doco run`. Case P1-1.
2. data-engineer (faults/ only) + a second data-engineer (detector/ only). Then the lead assigns `doco scenario` and `doco incidents` to one of them. Cases P1-2, P1-3, P1-4, P1-5.
3. data-engineer: complete reset after any fault. Case P1-6.
4. Optional, only if its values are set: Databricks target. Case P1-7.

LOOP, for each wave
PLAN with planner -> failing tests from test-writer -> BUILD with the agents above -> lead runs `make check` and each case -> FIX by sending the exact error to the owner of the cause -> RECORD and commit -> next wave.

PHASE RULES
- Every fault has apply(seed) and revert(). Different seeds must change different things.
- The detector must not import from faults/. It may only see what a real failure would show.
- Make no LLM calls in the product code in this phase.

EXIT
Met only when this conversation shows all three, produced after the last code change:
(a) `make check`, run by you, exits 0;
(b) `make phase-check PHASE=1`, run by you, ends with "PHASE 1: ALL BLOCKING CASES PASS";
(c) the verifier agent's score table and its last line "VERDICT: FINAL", quoted by you, with every blocking case at 8 or higher.
If the verdict is NOT FINAL, send the first problem to its owner and continue the loop.

STOP EARLY and report if one case fails 3 times, you need something only the owner can provide, a protected file looks wrong, or 25 turns have passed.
```

---

## Phase 2: An agent that fixes one failure

```text
/goal PipelineDoco Phase 2 is final, as defined under EXIT.

You are the lead. Follow the team loop, brief format and parallel rules in CLAUDE.md.

READ FIRST
docs/PROGRESS.md, docs/phases/phase-2.md, and ARCHITECTURE.md sections 3, 8, 9 and 13.

START
Run `make phase-check PHASE=1`. If Phase 1 is broken, fix that first. Then run `make phase-check PHASE=2` and print the table.

WAVES
0. Lead: add Evidence, Diagnosis, Patch, ValidationResult and HealResult to core/contracts.py.
1. ai-engineer: LLM client, then the MCP server + data-engineer: read-only connection, SELECT-only check, patch policy and sandbox. Cases P2-1, P2-5.
2. ai-engineer: LangGraph graph (gather, diagnose, propose) + platform-engineer: pull request opener in local mode. Then ai-engineer connects graph, sandbox and opener. Cases P2-2, P2-3.
3. ai-engineer: attempt limit and escalation, then handling of instructions hidden in logs. Cases P2-4, P2-6.

LOOP, for each wave
PLAN with planner -> failing tests from test-writer, with recorded LLM responses -> BUILD with the agents above -> lead runs `make check` and each case -> FIX: read the healing trace first, decide whether evidence, diagnosis, patch or validation failed, and send the exact error to that owner -> RECORD and commit -> next wave.

PHASE RULES
- P2-5 passes before the healing agent runs live for the first time.
- The ai-engineer never edits core/policies/ or sandbox/. The agent must not be able to change its own checks.
- Fix failures by improving evidence, tools or validation. Never put the expected answer in a prompt.
- Nothing under src/pipelinedoco/agent/ may mention a fault ID or seed.
- Use --pr-mode local. P2-7, the real pull request, belongs to the owner.
- Print the total live LLM cost at the end.

EXIT
Met only when this conversation shows all three, produced after the last code change:
(a) `make check`, run by you, exits 0;
(b) `make phase-check PHASE=2`, run by you, ends with "PHASE 2: ALL BLOCKING CASES PASS";
(c) the verifier agent's score table and its last line "VERDICT: FINAL", quoted by you, with every blocking case at 8 or higher.
If the verdict is NOT FINAL, send the first problem to its owner and continue the loop.

STOP EARLY and report if one case fails 3 times, you need something only the owner can provide, a protected file looks wrong, or 30 turns have passed.
```

---

## Phase 3: RAG, evals and guardrails

```text
/goal PipelineDoco Phase 3 is final, as defined under EXIT.

You are the lead. Follow the team loop, brief format and parallel rules in CLAUDE.md.

READ FIRST
docs/PROGRESS.md, docs/phases/phase-3.md, docs/EVALS.md, and ARCHITECTURE.md sections 9 to 11.

START
Run `make phase-check PHASE=2`. If it is broken, fix that first. Then run `make phase-check PHASE=3` and print the table.

WAVES
1. data-engineer: faults F04 to F12, B01 and the three silent-failure checks + ai-engineer: eval runner and report format. Cases P3-3, P3-4.
2. data-engineer: totals and past-day rules + ai-engineer: knowledge base, hybrid search and search_knowledge. Cases P3-5, P3-6, P3-1, P3-2.
3. Lead: run the dev eval without RAG first, then with RAG. Cases P3-8, P3-7.

LOOP A, for waves 1 and 2
PLAN with planner -> failing tests from test-writer -> BUILD with the agents above -> lead runs `make check` and each case -> FIX by sending the exact error to the owner of the cause -> RECORD and commit -> next wave.

LOOP B, after wave 3, 4 rounds at most, one change per round
MEASURE  Print all metrics with counts.
SORT     planner reads the failed cases and groups them: detection, triage, retrieval, diagnosis, patch or validator.
CHOOSE   Largest group. If wrong pull requests exist, take those first.
CHANGE   One owner makes one general change that would also help faults outside this test set. No parallel work here.
COMPARE  `make eval-smoke`, then `make eval-dev`. Keep the change only if it helps and wrong_fix_rate does not rise. Otherwise the same agent undoes it.
RECORD   Write the numbers in docs/PROGRESS.md, including rounds that did not help.

PHASE RULES
- No agent opens evals/holdout/ or runs `make eval-holdout`. P3-9 belongs to the owner.
- Incidents from eval cases never enter the knowledge base.
- If RAG does not help, report that. It is a valid result.
- One case is 5 points of fix_rate, so do not call a one-case change an improvement.

EXIT
Met only when this conversation shows all four, produced after the last code change:
(a) `make check`, run by you, exits 0;
(b) `make phase-check PHASE=3`, run by you, ends with "PHASE 3: ALL BLOCKING CASES PASS";
(c) a table with the metrics for RAG and no RAG, with counts;
(d) the verifier agent's score table and its last line "VERDICT: FINAL", quoted by you, with every blocking case at 8 or higher.
If the verdict is NOT FINAL, send the first problem to its owner and continue the loop.

STOP EARLY and report if one case fails 3 times, the daily LLM budget is reached, you need something only the owner can provide, a protected file looks wrong, or 40 turns have passed.
```

---

## Phase 4: Fine-tuning and MLOps

```text
/goal PipelineDoco Phase 4 is final, as defined under EXIT.

You are the lead. Follow the team loop, brief format and parallel rules in CLAUDE.md.

READ FIRST
docs/PROGRESS.md, docs/phases/phase-4.md, the triage section of docs/EVALS.md, and ARCHITECTURE.md sections 12 and 14.

START
Run `make phase-check PHASE=3`. If it is broken, fix that first. Then run `make phase-check PHASE=4` and print the table.

WAVES
0. Lead: add TriageExample and TriagePrediction to core/contracts.py. In this phase only, data-engineer owns triage/dataset/ and ai-engineer owns the rest of triage/.
1. data-engineer: dataset generator and leakage checks + ai-engineer: scoring code and the logistic regression baseline on a small sample. Case P4-1.
2. ai-engineer: baselines on the full data, then the fine-tuned model, then the report. Cases P4-2, P4-3.
3. ai-engineer: champion in MLflow and fallback + data-engineer: drift checks in drift/. Cases P4-4, P4-7, P4-5, P4-6.

LOOP, for each wave
PLAN with planner -> failing tests from test-writer -> BUILD with the agents above -> lead runs `make check` and each case -> FIX: name the cause (data, labels, leakage, training or serving) and send the exact error to that owner -> RECORD the run in MLflow and docs/PROGRESS.md, commit -> next wave.

PHASE RULES
- Both baselines are finished before any fine-tuning.
- The taxi project and faults F04 and F09 never appear in training data.
- Choose the champion on unseen data. If logistic regression or the prompted LLM wins, register that one and say so.
- If training needs a GPU, prepare a notebook and a data file, stop, and tell the owner exactly what to run and what to bring back.
- Do not adjust anything after seeing the unseen scores. If a change is needed, tell the owner why first.

EXIT
Met only when this conversation shows all four, produced after the last code change:
(a) `make check`, run by you, exits 0;
(b) `make phase-check PHASE=4`, run by you, ends with "PHASE 4: ALL BLOCKING CASES PASS";
(c) one table with all three models, their scores on seen data, the unseen project and unseen faults, plus cost and latency;
(d) the verifier agent's score table and its last line "VERDICT: FINAL", quoted by you, with every blocking case at 8 or higher.
If the verdict is NOT FINAL, send the first problem to its owner and continue the loop.

STOP EARLY and report if one case fails 3 times, a GPU run is needed, you need something only the owner can provide, a protected file looks wrong, or 30 turns have passed.
```

---

## Phase 5: Ship it

```text
/goal PipelineDoco Phase 5 is final on the local address, as defined under EXIT.

You are the lead. Follow the team loop, brief format and parallel rules in CLAUDE.md.

READ FIRST
docs/PROGRESS.md, docs/phases/phase-5.md, and ARCHITECTURE.md sections 14 to 17.

START
Run `make phase-check PHASE=3`. If it is broken, fix that first. Set BASE_URL to the local address. Then run `make phase-check PHASE=5` and print the table.

WAVES
0. Lead: add the API request, response and event types to core/contracts.py. Web and API are built against these.
1. platform-engineer: API, worker and queue with idempotent healing. Cases P5-1, P5-2, P5-4.
2. platform-engineer (API only): login, user isolation, live events, rate limit and daily budget + a second platform-engineer (web/ only): the three dashboard screens. Cases P5-3, P5-5, P5-6.
3. platform-engineer (infra/ and .github/ only): Terraform and CI + data-engineer (adapters/kafka/ only): stream input. Cases P5-7, P5-8.
4. platform-engineer: Prometheus metrics and Grafana dashboards. Then the lead writes the README.

LOOP, for each wave
PLAN with planner -> failing tests from test-writer at the right level (unit, API or browser) -> BUILD with the agents above -> lead runs `make check` and each case -> FIX: find the layer first (web, API, queue, worker, agent or infrastructure) and send the exact error to that owner -> RECORD and commit -> next wave.

PHASE RULES
- An API route never waits for the healing agent. It returns 202 and the worker does the job.
- Every public action that can cost money has a rate limit and counts toward the daily budget.
- Label replayed runs in the dashboard as recordings.
- For Terraform, run only fmt, init, validate and plan. Never apply or destroy.
- Look at each dashboard page in a real browser at phone and laptop width before accepting it.
- The README quotes only numbers found in evals/reports/, and uses the holdout result.

EXIT
Met only when this conversation shows all four, produced after the last code change:
(a) `make check`, run by you, exits 0;
(b) `make phase-check PHASE=5`, run by you, ends with "PHASE 5: ALL BLOCKING CASES PASS";
(c) a deployment checklist for the owner: the plan summary, main cost drivers, secrets to set, and commands to run in order;
(d) the verifier agent's score table and its last line "VERDICT: FINAL", quoted by you, with every blocking case at 8 or higher.
If the verdict is NOT FINAL, send the first problem to its owner and continue the loop.

STOP EARLY and report if one case fails 3 times, you need something only the owner can provide, a protected file looks wrong, or 40 turns have passed.
```

After you deploy, set `BASE_URL` to the public address and run `make phase-check PHASE=5` again.
