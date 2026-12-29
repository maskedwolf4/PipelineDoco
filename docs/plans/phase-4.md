<!-- From the planner, 2026-12-29. Nothing is built yet. Read the order in docs/PROGRESS.md first. -->

# Phase 4 plan, phase 3 clean-ups, and one selected evaluation

Planner report, 2026-12-29. It follows your last message: no worktree, no 15 remaining cases, no second full run. The repository is unchanged, my scratch subfolder is deleted, nothing is running and no model call was made. "Not measured" marks what needs a download, with the command that measures it.

## 0. Order

| Step | Who | Done when |
|---|---|---|
| 0 | lead: wave 0 | `uv sync` works, `make check` is green |
| 1 | ai-engineer: Brief A | its tests pass |
| 2 | data-engineer: Brief B, in parallel with ai-engineer: Brief C | P4-1 passes, small-sample tests pass |
| 3 | ai-engineer: Brief D | models trained on training data only, freeze commit made, report says `incomplete` |
| 4 | ai-engineer: Brief E, in parallel with data-engineer: Brief F | P4-4, P4-5, P4-6 pass, P4-7 works in mock mode |
| 5 | phase 5 code | the other planner |
| 6 | new Groq key, then section 4 | live results |

test-writer writes the named tests before each brief.

**Wave 0, lead**

`core/contracts.py`:
```python
Split = Literal["dev", "smoke", "holdout", "selected"]
TriageAction = Literal["retry", "fix", "escalate"]


class TriageExample(Contract):
    id: str
    project: str
    fault: str
    variant: int
    split: Literal["train", "seen", "unseen_project", "unseen_fault_types"]
    label: TriageAction
    failure_kind: FailureKind
    failed_node: str
    error_text: str
    schema_diff: dict[str, RelationDiff] | None
    text: str  # all that a model reads
    group: str  # near-duplicates share it
    rewritten: bool  # wording changed by our code, not a real log


class TriagePrediction(Contract):  # also the LLM's schema: no defaults
    action: TriageAction
    confidence: float
```
- **`pyproject.toml`, main:** `scikit-learn`, `mlflow-skinny`, `sqlalchemy`, `alembic`, plus `onnxruntime`, `tokenizers`, `numpy` (already installed through fastembed).
- **`pyproject.toml`, group `train`:** `torch` from the index `https://download.pytorch.org/whl/cpu`, `transformers`, `onnx`, `onnxscript`. Add mypy overrides for untyped packages.
- **`.env.example`:** `MLFLOW_TRACKING_URI=` (empty means `sqlite:///<repo>/mlruns/mlflow.db`). The owner's `.env` probably still has `http://localhost:5000`; that line must be emptied, or every load fails.
- **`.env.example`, also:** `TRIAGE_MIN_CONFIDENCE=0.6`.
- **No change** to `docker-compose.yml` (no MLflow server) or the `Makefile`.

## 1. Briefs

### Brief A
**CASE** Phase 3 clean-ups, two lessons, split `selected`.
**GOAL** Do what no longer has to wait, and make the selected evaluation possible.
**FILES** `evaluation/__init__.py`, `evaluation/report.py`, `agent/graph.py`, `agent/prompts.py`, `entrypoints/cli/ai.py`; tests `test_evaluation.py`, `test_agent_graph.py`, `test_knowledge.py`.
**READ** end of `docs/plans/phase-3.md`; D31, D32; `sandbox/__init__.py`.
**CONTRACT**
1. `report.save` replaces the home path and the Linux user name in every text with `<user>`.
2. `AGENT_PATHS` gains `src/pipelinedoco/evaluation/__init__.py` and `src/pipelinedoco/triage`.
3. A half-loaded knowledge base gets its missing test: fewer points than chunks gives the `kb load` error.
4. **The patch step learns why it was refused.** `prompts.refusal(validation: ValidationResult) -> str`, plain code, passed to `prompts.propose(evidence, cause, refusal="", last_patch="")`.
   - `reply`, `policy`, `apply`: one fixed sentence each.
   - `build`: the node name and the error class only ("stg_trips: Conversion Error").
   - `metrics`: our own metric names and the number of days ("fct_daily_revenue.revenue_total is wrong on 31 days").
   - Never a quoted value or a log line (D31). Names must match `PLAIN_NAME`.
   - The last patch goes in an untrusted block, at most 1,500 characters.
5. Two general lines in `PROPOSE`: DuckDB's `regexp_replace` changes only the first match without the option `'g'`; when cleaning a number, keep its minus sign.
6. `report.SELECTED` (section 4), `load_cases("selected")`. `compare` returns `cases` and, below 37 cases, `note`: "13 cases, about one per fault type: one case is noise".

**TESTS** `uv run pytest -q tests/test_evaluation.py tests/test_agent_graph.py tests/test_knowledge.py`
- `test_report_hides_the_user_name`
- `test_running_a_case_counts_as_agent_code`
- `test_half_loaded_knowledge_is_refused`
- `test_refusal_never_contains_log_text`: a planted order in a build error does not reach the prompt
- `test_second_patch_sees_why_the_first_failed`
- `test_selected_covers_every_fault_once`
- `test_compare_says_how_small_the_split_is`

**NOT THIS** The honesty rule (F04 seed 4) and the 3,000-token limit stay. Do not touch `cases.toml`.

### Brief B
**CASE** P4-1, dataset without leakage.
**GOAL** Build labelled incidents from five projects and taxi, with real dbt errors.
**FILES** `triage/text.py`, `triage/dataset/__init__.py`, `triage/dataset/projects.py`, `entrypoints/cli/data.py`, `evals/triage/`, `.dvc/`; tests `test_triage_dataset.py`.
**READ** `faults/__init__.py`, `detector/__init__.py`, `adapters/dbt.py`, sections 2 and 3 below.
**CONTRACT**
- `text.clean(kind, node, error, schema_diff) -> str`, at most 400 characters:
  ```
  kind: test_failure
  test: unique            (unique, not_null, accepted_values, relationships, other; from the node name)
  error: <cleaned>
  source: removed DOUBLE; added DOUBLE
  ```
  - Names of columns, tables, models, files and projects become `COL`, `TABLE`, `MODEL`, `FILE`; numbers become `N`.
  - Quoted values become their shape (`Z132` to `A999`), so the injected value is not readable but a format change is.
  - Paths and "LINE n" code excerpts are removed.
- `dataset.build() -> dict`, `load() -> list[TriageExample]`, `leakage(examples) -> list[str]`, `stats() -> dict`.
- `doco dataset stats --json`: `{"examples", "by_split", "distinct_texts", "rewritten", "dropped", "leakage": []}`. Exit 1 if `leakage` is not empty or the file's md5 differs from the `.dvc` pointer.
- **Splits:** 5 projects × 10 faults × 20 variants = 1,000 candidates.
  - Near-duplicates (token-set Jaccard 0.9 or more on `text`) form a group, and a group is never split.
  - `seen`: 40, 4 per fault, from groups held out of training.
  - `unseen_project`: 40, taxi, 4 per fault, the 10 training fault types.
  - `unseen_fault_types`: 40, F04 and F09, 4 per project.
  - A test example that is a near-duplicate of a training example is dropped and counted.
- **`leakage` lists:** taxi, F04 or F09 in `train`; any train/test pair at 0.9 or more; one id in two splits.
- **Noise,** by a seeded generator: log prefixes, truncation, "Also failed" lists. About 30% are rewritten into the wording of other engines (Postgres, BigQuery, Snowflake, Databricks) and marked `rewritten`.
- **Versioning:** `uvx --from dvc==3.68.0 dvc add evals/triage/dataset.jsonl`; commit the pointer. Set `core.analytics false`. No remote: a fresh clone runs `doco dataset build`, and the md5 proves that it is the same data.
- **Generator process:** a child process with a clean environment (as in `adapters/dbt.py`), a temporary HOME and `threads: 1`.
- **Generator checks:** fixed dates and no `now()`. A variant without the expected symptom stops the build.

**TESTS** `uv run pytest -q tests/test_triage_dataset.py`, using a three-model project in `tmp_path`
- `test_text_hides_names_values_and_project`
- `test_text_keeps_the_shape_of_a_value`
- `test_leakage_finds_taxi_f04_f09_and_near_duplicates`: each planted once
- `test_groups_are_never_split`
- `test_same_seed_same_file`
- `test_benign_change_is_no_example`
- `test_wrong_symptom_stops_the_build`

Then `make phase-check PHASE=4 CASE=P4-1`.
**NOT THIS** No LLM. No B01. No seeds of the fault catalog: taxi examples use other columns and values than `faults/__init__.py`, so no holdout case is imitated on purpose.

### Brief C
**CASE** Scoring, logistic regression, prompted baseline, all on a small sample.
**GOAL** Everything that scores a model, before the full data exists.
**FILES** `triage/models.py`, `triage/evaluation.py`, `adapters/llm/client.py`, `adapters/llm/tracing.py`, `adapters/llm/mock/triage.json`; tests `test_triage_models.py`, `test_triage_evaluation.py`.
**CONTRACT**
- `models.train_tfidf(examples) -> bytes` (joblib): word 1-2-grams, `LogisticRegression(class_weight="balanced")`.
- `models.predict_tfidf(artifact, texts)` and `models.ask_llm(texts, incident_id=None)`, both returning `list[TriagePrediction]`. The agent later calls `ask_llm` with one text, the baseline with 15.
- `client.complete` accepts `incident_id: str | None`.
- `evaluation.score(examples, predictions) -> {"macro_f1", "correct", "of", "confusion"}`. Macro-F1 averages over the labels present in the truth.
- `doco triage-eval run --model NAME` (command added in Brief D) appends every prediction to `evals/triage/predictions/<protocol>-<model>.jsonl` after each batch, and resumes. `protocol` = `git.code_id` over `triage/` and the `.dvc` pointer. It refuses uncommitted changes there, and `LLM_MODE=mock` for the LLM.
- **`doco triage-eval report --json`**
  - `models` always has `tfidf_logreg`, `prompted_llm`, `finetuned`, plus the reference row `rules` (today's `triage()` with D41).
  - Each has `seen`, `unseen_project`, `unseen_fault_types`, `open` (only cases that no hard rule decides), `usd_per_1000`, `ms_per_example`. Top-level `unseen_project` and `unseen_fault_types` repeat the comparison.
  - `earlier_protocols` counts older frozen versions that were scored, so a second look is visible.
  - **While anything is unscored:** `"status": "incomplete"`, the model shows `{"status": "not_measured", "scored": 0, "of": 120}` with no `macro_f1`, and **exit code 1**. P4-2 and P4-3 stay red until the LLM is measured.

**TESTS** `uv run pytest -q tests/test_triage_models.py tests/test_triage_evaluation.py`
- `test_report_is_incomplete_without_llm_scores`: exit 1, no number for it
- `test_llm_baseline_resumes_after_a_limit`
- `test_mock_answers_are_never_scored`
- `test_changed_prompt_starts_again`
- `test_macro_f1_matches_a_hand_count`

**NOT THIS** No examples or fault names in the prompt.

### Brief D
**CASE** P4-2, P4-3 (code), fine-tuned model, freeze.
**FILES** `triage/train.py`, `triage/models.py`, `triage/evaluation.py`, `entrypoints/cli/ai.py`; test `test_triage_train.py`.
**CONTRACT**
- **Model:** `google/bert_uncased_L-2_H-128_A-2`, pinned to `30b0a37ccaaa32f332884b96992754e246e48c5f`; all layers trained. Exported to ONNX, so the agent needs only `onnxruntime` and `tokenizers`, not torch.
- **Fixed settings:** 256 tokens, batch 16, 8 epochs, learning rate 5e-5, seed 42, balanced class weights. Only a grouped 5-fold run on `train` may change them, and only before the freeze.
- `doco model train` trains both local models and logs parameters, fold scores, artifacts and the dataset md5 to MLflow.
- **Choice rule, in code:** highest mean macro-F1 of the two unseen sets. Models within 0.05 count as equal; then the cheaper, then the faster wins.

**The freeze.** One commit holds dataset pointer, both trainings' settings, LLM prompt, batch size, threshold 0.6, choice rule and scoring code. Only after it does anyone run `triage-eval run`. The LLM prompt is thus fixed before any unseen score is seen, although its own scores come later. A later change gives a new protocol and shows in `earlier_protocols`.
**TESTS** `test_training_never_reads_a_test_split`, `test_onnx_and_torch_agree` (skipped without the group), `test_choice_rule_prefers_the_cheaper_on_a_tie`.
**DONE** Both local models scored on 120 examples; the report says `incomplete`.

### Brief E
**CASE** P4-4, P4-7: champion in the agent, with fallback.
**FILES** `triage/__init__.py`, `adapters/mlflow.py`, `agent/__init__.py`, `agent/graph.py`, `entrypoints/cli/ai.py`, `evaluation/__init__.py`; tests `test_triage_agent.py`, `test_agent_graph.py`.
**CONTRACT**
- `triage.hard_rule(kind, node, schema_diff) -> Route | None`, in this order:
  1. `source_missing`, `infrastructure`: `retry`. A patch cannot create a file or a connection.
  2. `silent_drift` with a node starting `raw.`: `escalate` (D35).
  3. `model_error` with a column removed and none added: `escalate` (D41).
  4. An unknown kind: `escalate`. Otherwise `None`.
- `triage.choose(text, incident_id) -> Decision(action, confidence, source, version, reason)`. The champion answers; if it cannot be loaded or its confidence is below 0.6, `ask_llm` answers; if that fails too, today's default `fix`, which the diagnosis can still turn into `escalate`.
- **Graph:** a new node `decide` after `gather`. Route = `hard_rule(...) or choose(...)`. It saves `triage` in the checkpoint, and `agent.triage(incident_id)` reads it. No database change. `_after_diagnose` stays, so `escalate` never becomes `fix`.
- **`--triage-down` is a real outage:** `heal(..., triage_down=True)` points the tracking address at `http://127.0.0.1:9`, where nothing listens, with no HTTP retries. The normal loading code fails with "connection refused" and the fallback runs.
- **Output:** `heal --json` and `scenario --json` gain `triage`, so P4-7 shows `"source": "prompted_llm"`.
- **Registry:** one registered model `triage`; each version has the tags `kind`, `protocol`, `provisional`. If the LLM wins, its artifact is the prompt and the model name.
- **`doco model register`** applies the choice rule. While the LLM is unscored it chooses among the local models with `provisional=true`. After the baseline, run it again: it moves the alias if needed and sets `provisional=false`.
- **`doco model show --alias champion --json`:** `{"name", "version", "kind", "provisional", "reason"}`.
- Set `MLFLOW_DISABLE_TELEMETRY=true`. Eval `settings` include champion version and threshold.

**TESTS**
- `test_a_hard_rule_beats_the_model`: all three rules, model says `fix`
- `test_diagnosis_can_still_escalate`
- `test_escalate_never_becomes_fix`
- `test_outage_is_a_refused_connection`
- `test_low_confidence_asks_the_llm`
- `test_provisional_is_shown_and_removed`

Then P4-4, and P4-7's command with `LLM_MODE=mock` (label it mocked).
**NOT THIS** `data.py` belongs to Brief F, which adds `--triage-down` to `scenario`.

**What the model really decides: little.** Rules decide F05, F07, F10, F11 and F12, 10 of the 34 dev fault cases. For the other 24 the model chooses, in practice, between `fix` and `escalate`. Today all 24 start as `fix` and the diagnosis corrects them. So the model can save a wrong patch for F08 and F09 (4 cases), and can wrongly stop 20 good repairs. It can never cause a pull request that today's rules would have prevented. Say this in the README.

### Brief F
**CASE** P4-5, P4-6: drift.
**FILES** `drift/__init__.py`, `entrypoints/cli/data.py`; test `test_drift.py`.
**CONTRACT**
- Compare 50 incidents with the training data by two distances (total variation): the mix of kind and test type, and the words of `text`.
- Limits come from the data: the 99.5th percentile of 1,000 random draws of 50 from training. No new dependency.
- `doco drift check --json`: `{"drift_detected", "simulated", "source", "incidents", "mix", "words", "limits"}`.
- `--simulate none`: 50 training examples, compared with the rest. It proves only that chance raises no alarm.
- `--simulate shifted`: 50 examples from `unseen_project` and `unseen_fault_types`, real generated incidents of kinds never trained on.
- Without the option: the newest 50 incidents in Postgres. **Expect an alarm:** they are all taxi, and mostly F01.
- Add `--triage-down` to `scenario`, passed to `agent.heal(triage_down=...)`.

**TESTS** `test_none_rarely_alarms` (at most 2 of 20 seeds), `test_shifted_always_alarms` (20 of 20), `test_too_few_incidents_is_an_error`. Then P4-5 and P4-6.
**NOT THIS** No retraining, no schedule.

## 2. The five projects, for the owner to accept

Built on this machine with dbt 1.12.8, dbt-duckdb 1.12.0, DuckDB 2.0.1.

| Project | Commit | Licence | Archive | Result |
|---|---|---|---|---|
| github.com/dbt-labs/jaffle_shop_duckdb (shop) | `20cc904370818ceab08cf19f8fd196e9e81def88` | Apache-2.0 | 0.5 MB | 28 of 28 pass |
| github.com/Data-Engineer-Camp/dbt-dimensional-modelling (AdventureWorks sales) | `f04d1876137e212e8c133ba75622aeec98bab225` | MIT | 2.3 MB | 65 of 65 pass |
| github.com/lelouvincx/zero-dollar-data-stack (GitHub issues) | `5c9ef1fc44f83433143349b7ec3c845760c6a799` | MIT | 0.1 MB | 35 of 35 pass |
| github.com/ftupas/dbt-spotify-analytics (music plays) | `5cb4b49b81f276c32dcf0aeab58c2fed4e358d36` | MIT | 0.8 MB | builds without 2 tests written for an old dbt_utils |
| github.com/datadisciple/strava-datastack (sport) | `0d64a431d745216c1f6dcbfa4b5961ed6eb8111b` | MIT | 0.1 MB | 5 chosen models build |

- The last three ship no data, so we create small raw tables in SQL. The Strava models are used without their own YAML, which needs three packages.
- Three projects need `dbt_utils` 1.3.3 (82 KB). I put it in place of the older pinned versions.
- Generic tests that a project lacks are added as test files that call `test_unique` and similar.
- **Rejected:** `jaffle-shop`, `mrr-playbook` and `attribution-playbook` (GitHub shows no licence), Fivetran packages (their staging macros are built to fill missing columns with null, which would hide F01 and F07; from knowledge, not tested), ADE-bench (we may publish a score on it).

**General fault types**

| Fault | In any project |
|---|---|
| F01, F07 | A used column is renamed, or removed |
| F02 | A number arrives as text |
| F03 | Rows of a keyed table are repeated |
| F05 | An input file is missing, empty or cut off |
| F06 | A lookup table repeats a key, and a total no longer matches the raw data |
| F08 | An unknown value in a column with a fixed list |
| F10 | A measure changes its unit (cents, milliseconds, metres) |
| F11 | A timestamp moves by some hours; date-only sources get a time of day in our raw table |
| F12 | Lock, refused connection, timeout, HTTP 503, reset |

F06 leaves out the uniqueness test of that lookup table, as D18 does for taxi. F05 and F12 need no dbt: they are real errors from DuckDB, sockets and a local server.

## 3. Measurements

**Generation.** In-process dbt with one saved manifest, a copied database file and changes by SQL. Seconds per example: Strava 0.74, taxi 0.97 (3,000 rows), jaffle 1.02, GitHub 1.94, Spotify 1.97, AdventureWorks 2.41. A separate dbt process took 9.7 to 13.2 s for the first three.
- **Calculated total: about 25 minutes** in one process, at most 250 MB. I ran about 80 examples, not 1,000.
- Call `DuckDBConnectionManager.close_all_connections()` after each run, or the next file cannot be opened.
- Checked for real error texts: all ten faults in most projects. Some columns give the wrong symptom (F10 in Spotify failed a uniqueness test), which is why the build must check it.

**Downloads** (PyPI and Hugging Face metadata, 0.5 MB/s)

| What | MB | Minutes |
|---|---|---|
| scikit-learn with scipy | 46 | 1.5 |
| mlflow-skinny, sqlalchemy, alembic | 10 | under 1 |
| (full `mlflow`, not chosen) | 153 | 5 |
| dvc through `uvx`, outside the project | 11 and shared packages | 1 |
| torch 2.16.0 CPU, group `train` | 223 | 7.5, or none: uv's cache already holds this wheel |
| transformers and its packages | 26 | 1 |
| onnx, onnxscript | 6 more | under 1 |
| tiny BERT | 18 | 1 |

**Why tiny BERT:** training the last layers of the installed embedding model is not possible, because its file is a quantized ONNX model. It would need torch as well, and 134 MB of original weights. A head alone is not fine-tuning.

**Not measured, first commands tomorrow**
- MLflow on SQLite without the full package: `uv run python -c "import mlflow; mlflow.set_tracking_uri('sqlite:////tmp/t.db'); mlflow.MlflowClient().create_registered_model('t')"`. If it fails, take the full package.
- Training time and memory: `/usr/bin/time -v uv run --group train doco model train`. I expect a few minutes; above 20, reduce to 4 epochs before the freeze.
- Load time and memory of the champion inside `doco heal`.

## 4. The selected evaluation, fixed now

**Rule:** for every fault type and B01, the lowest dev seed that no live trial has used.

`SELECTED = F01-2, F02-3, F03-3, F04-2, F05-1, F06-2, F07-2, F08-2, F09-2, F10-1, F11-1, F12-1, B01-1` (13 cases: 5 fix, 2 retry, 5 escalate, 1 benign)

**Not completely fresh, say so:** the unfinished full run already ran F01-2, F02-3, F03-3, F04-2, F05-1 and F06-2. F02-3 failed there, and lesson 4 of Brief A comes partly from it.

**Expected use per run**

| Cases | Requests | Tokens | Basis |
|---|---|---|---|
| F01, F02, F03, F04, F06 | 14 | 42,300 | measured, the same cases |
| F07, F08, F09 | 3 | 10,000 | average measured diagnosis |
| F10, F11 | 2 | 10,300 | average diagnosis of a silent failure |
| F05, F12, B01 | 0 | 0 | no model |
| **With RAG** | **19** | **about 63,000** | |
| **Without RAG** | 19 | about 55,000 | documents are about 2,300 characters per diagnosis |

Each run takes about 15 to 20 minutes, because every request reserves 3,000 output tokens of the 8,000 a minute.

**Commands**
```
LLM_MODE=live uv run doco eval --split selected
LLM_MODE=live uv run doco eval --split selected --no-rag
uv run doco eval compare --a rag --b no-rag --split selected --json
```
Reports are named `<time>-selected-rag.json`. P3-7 and P3-8 stay open. Every number is quoted with its count, "selected, 13 cases", and D36.

**The whole day**

| Item | Requests | Tokens |
|---|---|---|
| Prompted baseline: 120 examples, 15 per request | 8 | 31,000 (estimated) |
| Phase 2: P2-2, P2-3, P2-6 | 6 | 17,500 |
| P4-7 | 3 | 6,300 |
| Selected, both runs | 38 | 118,000 |
| Unsure champion asks the LLM, at most | 14 | 8,000 |
| Phase 5, one live healing | 2 | 5,500 |
| **Total** | **71** | **about 186,000** |

Phase 5 with 10 requests (27,000 tokens) would make about 208,000 and **does not fit**. Cut in this order:
1. Phase 5 to one live healing (already done above).
2. The run without RAG continues the next day. It resumes without loss if no agent code changes.
3. Never shorten the baseline: a partial one counts as not measured.

Token use was the binding limit on 2026-12-29: it stopped at 206,678 recorded tokens and 66 requests.

## 5. Final checks, nothing twice

**Without the model, after the last code change**
1. `make check`, then the live database tests.
2. `make phase-check PHASE=1`, then `PHASE=3` (P3-7 and P3-8 fail, as agreed).
3. The evaluation rehearsal with fake replies; phase 5 with replayed answers.
4. Commit. From here on, no change to agent code.

**With the new key, in this order**
1. `LLM_MODE=live uv run doco triage-eval run --model prompted_llm`, then `doco model register`. First, because the champion is part of what the evaluation measures.
2. `make phase-check PHASE=2`, then `PHASE=4`. They come before the evaluation, because a failure here means a code change.
3. The two selected runs, then `compare`.
4. `make phase-check PHASE=5`.
5. verifier.

A change to agent code after step 3 makes both reports outdated.

**Provable without the quota:** P4-1, P4-4 (provisional), P4-5, P4-6, both local models' scores. **Waits:** P4-2, P4-3, P4-7, the final champion. The full dev run on the combined code ("Run the dev eval again") stays open; the 22 saved cases belong to the phase 3 code and cannot be mixed in.

## 6. Risks

- **Test type nearly gives away the label in training** (`accepted_values` is always `escalate`). A high score on seen data then means a lookup table. `not_null` and `relationships` never appear in training, so small models may do badly on unseen fault types. That would be an honest result.
- **40 examples per set is small:** one set's score can be off by about 8 points. The 0.05 tie rule helps only a little.
- Many of the 1,000 examples become identical after cleaning. `distinct_texts` shows how many are left.
- The baseline answers 15 examples at once, the agent asks for one. Accuracy and latency can differ.
- The champion lives in `mlruns/`, which git ignores. The phase 5 image must contain it. Tell the other planner.
- Registry files are loaded with pickle: load only our own.

## 7. Owner tasks

1. Accept the five projects.
2. Empty `MLFLOW_TRACKING_URI` in `.env`; put in the new Groq key.
3. Read 50 examples and check the labels.
4. P4-8, after the final champion.
5. `ARCHITECTURE.md` section 6 does not list `dataset build`, `triage-eval run`, `model train` and `model register`.

## 8. Open questions, with my default

| Question | Default |
|---|---|
| May the model see the type of the failed test? Section 12 names only kind, error and schema diff | Yes. Without it, all failed tests look the same. Record as a decision |
| Should the agent use a provisional champion? | Yes, visibly marked |
| May `rules` win as champion? | No, reference only. If it beats all three, say so |
| MLflow without a server? | Yes, a SQLite file |
| Is lesson 5 of Brief A tuning on dev cases? | Partly. Both lines are general facts; note it next to the numbers |

**Skipped:** MLflow server, DVC remote, larger models, scheduled drift checks. **Not checked:** training time, MLflow on SQLite, the five projects with DuckDB's file access locked (taxi ran with it).

## Settled by the lead

- The default answers to all open questions stand until the owner says otherwise, also for the five projects.
- The selected cases in section 4 are fixed (D44). They do not change after any result is seen.
