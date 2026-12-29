<!-- From the planner, 2026-12-29. The last section, "Settled during the build", wins over earlier ones. -->

# Phase 3 plan (one full dev run, as you amended)

## A. Read first

1. **P3-8 cannot pass with one full run.** An honest `eval compare` exits 1 when the no-rag report is missing. `make phase-check PHASE=3` then ends with "NOT FINAL, 1 of 8 blocking cases left", and EXIT (b) and (c) cannot be met. Phase 3 stays open until the owner approves a no-rag run (about 60 requests) or changes the case.
2. **F10 and F11 need a plain-code rule.** I hand-wrote "divide by 100" and "minus 5 hours" patches. Both passed the policy and every sandbox number, and their marts equal the clean ones. Only the route can stop these wrong pull requests.
3. **F06 cannot be fixed today.** `gather` shows only the failed model's SQL (`fct_daily_revenue`), but the honest fix is in `stg_zones.sql`.
4. **Test failures carry no values.** The text is only "Got 56903 results, configured to fail if != 0". dbt's `run_results.json` has `compiled_code`, so we can run it and attach the first rows (`Z146`; `7, 57`). That gives F03, F04 and F08 their evidence without model-written SQL, so D22 stays and `run_readonly_sql` stays unused.
5. **The sandbox is almost the answer key.** The last healthy run covers the same 31 days as the broken run, so matching it nearly equals "correct". A low `wrong_fix_rate` is partly built in. Say this next to every published number.

### Fixable faults against today's sandbox and policy
Honest fixes written by hand, run with real dbt on real data in the scratchpad. I called the policy and comparison functions directly, not `sandbox.validate` with its git worktree.

| Fault | Honest fix tried | Policy | Metrics compared by the sandbox | Marts equal clean | What blocks it today |
|---|---|---|---|---|---|
| F01 seed 1 | new column name | ok | 0 differences | yes | nothing |
| F02 seed 1 | `replace(…,'$','')`, then cast | ok | 0 | yes | nothing |
| F03 seed 1 | `select distinct`; `qualify row_number()` | ok | 0 | yes | thin evidence |
| F04: Z prefix on all days, Z from day 15, zero-padded | `replace`; `regexp_replace`; `ltrim`; int cast | ok | 0 | yes | no sample values |
| F06, 2 zones twice | `distinct` or `qualify` in `stg_zones` | ok | 0 | yes | triage escalates `silent_drift`; `stg_zones.sql` is not shown |
| F06, wrong: dedupe only in `int_trips_enriched` | – | ok | refused: `dim_zones` 267, not 265 | no | correctly refused |

- `raw.*` metrics differ after F01 and F02 on `fare_amount`: `raw.trips.fare_total` is not measured when the column is missing or text. The sandbox ignores `raw.*`, and the new totals rule must skip a missing raw total.
- Refused as they should be: F07 filled with 0, and F08 mapped to 0 (`card_trip_count` differs).
- F07 seeds must not make a dropped amount fully derivable. For `tolls_amount`, `total_amount` is the exact sum of its parts in 74.5% of rows, so a derived fix fails.

## B. Order (adapted from PROMPTS.md)

| Step | Who | Why |
|---|---|---|
| 0 | Lead | types, dependencies, compose |
| 0b | data-engineer, alone | moves `run_once` and adds the adapter functions that 1b and 1c need |
| 1a ∥ 1b | data-engineer: faults, detector ∥ ai-engineer: eval | as in PROMPTS.md |
| 2a ∥ 1c | data-engineer: totals, guards ∥ ai-engineer: retry route, evidence, D32 | 1c was in no wave, and it needs 1a's `failed_node` rule |
| 2b | ai-engineer, alone | also edits `graph.py`, so it cannot run beside 1c |
| 3 | Lead | cheap proof, freeze, one run |

`test-writer` goes first in every step. Tests that assert old behaviour and must change are named in the briefs.

---

## CASE 0: lead

**FILES** `core/contracts.py`, `pyproject.toml`, `uv.lock`, `.env.example`, `docker-compose.yml`, `AGENTS.md` if the owner agrees (ownership of `pipeline.py`), `docs/`

**CONTRACT**
```python
class NodeResult:
    ...
    sample: str = ""  # first rows of a failed test; untrusted, never decides the kind


class ValidationResult:
    ...
    tables: dict[str, str] = Field(default_factory=dict)  # mart -> content digest


Variant = Literal["rag", "no-rag"]
Action = Literal["fix", "retry", "escalate", "no_action"]


class LlmUsage(Contract):
    requests: int
    input_tokens: int
    output_tokens: int
    cost_usd: float


class CaseResult(Contract):
    fault: str
    seed: int
    details: dict[str, str]
    visibility: Literal["loud", "silent", "none"]
    expected_action: Action
    incident_id: str | None
    failure_kind: FailureKind | None
    failed_node: str | None
    outcome: Outcome | None  # None: no incident was raised
    tables: dict[str, str]
    clean_tables: dict[str, str]  # stored, so scoring can be redone later
    attempts: list[dict[str, Any]]  # diagnosis, patch, validation, cost_usd per attempt
    evidence: list[Evidence]  # includes the retrieved documents
    usage: LlmUsage
    seconds: float | None
    finished_at: datetime


class EvalReport(Contract):
    git_sha: str
    code_id: str
    split: Literal["dev", "smoke", "holdout"]
    variant: Variant
    model: str
    settings: dict[str, str]
    cases: int
    metrics: dict[str, float | None]
    counts: dict[str, tuple[int, int]]
    results: list[CaseResult]
```
- **Dependencies:** `fastembed>=0.10`, `qdrant-client>=1.21`. Main wheels: onnxruntime 27.8 MB, numpy 16.4, grpcio 7.4, pillow 7.1, hf-xet 4.4, tokenizers 1.9, others about 2. Total about 67 MB.
- **`.env.example`:** `EMBEDDING_MODEL=BAAI/bge-small-en-v1.5`, `RETRY_WAITS_SECONDS=10,20`.
- **Compose:** `qdrant/qdrant:v1.21.0` (75 MB download), `127.0.0.1:6333:6333`, a volume, `mem_limit: 256m`, `QDRANT__TELEMETRY_DISABLED=true`. For the healthcheck use bash `/dev/tcp/127.0.0.1/6333`, because I expect no curl in the image. Check both.
- **Model choice:** bge-small-en-v1.5, 384 dimensions, MIT, 67 MB, CPU. Expect 200 to 300 MB of memory (my estimate, not measured). All new downloads: about 210 MB, about 7 minutes.

---

## CASE 0b: shared plumbing (data-engineer)

**GOAL** Everything the eval and the retry route need, without changing what `doco run` does.
**FILES** new `src/pipelinedoco/pipeline.py`; `entrypoints/cli/data.py`; `adapters/{warehouse,dbt,postgres,git}.py`; `sandbox/__init__.py`; `detector/__init__.py` (sample text only)
**READ** those files; `tests/test_cli_run.py`, `test_cli_scenario.py`, `test_log_injection.py` (they patch `data.run_once` and `data.reset_all`)

**CONTRACT**
```python
# pipeline.py: moved from cli/data.py. data.py imports the names, so data.run_once still exists.
def run_once(target: Target = "duckdb", *, record_incident: bool = True) -> tuple[Run, Incident | None]
    # False: the run is stored, a new incident is returned but not stored (a retry is no second incident)
def reset_all() -> Run
# warehouse.py
def first_rows(db_path: Path, sql: str) -> str        # 5 rows, 40 characters per cell, 600 in all; "" on any duckdb.Error
def mart_digests(db_path: Path) -> dict[str, str]     # dim_zones, fct_daily_revenue, fct_zone_demand
# postgres.py
def last_healthy_metrics(target: Target) -> list[Metric]
def llm_usage(incident_id: str) -> LlmUsage
# git.py
def delete_heal_branch(incident_id: str) -> None      # only doco/heal-<first 8>; no error when absent
def code_id(paths: Sequence[str]) -> str              # sha256 of `git ls-tree -r HEAD -- paths`
def stale_commits(sha: str, paths: Sequence[str]) -> int
def uncommitted(paths: Sequence[str]) -> list[str]
```
- `mart_digests`: sha256 over sorted column names and all sorted rows. Numbers cast to `decimal(38,6)`, dates to timestamp, the rest to text. A changed type is equal; an extra column or row is not.
- `sandbox._check` stores `mart_digests(copy)` in `tables` when it passes. This is how the eval gets the patched marts without another build. The sandbox never compares it and never shows it to the model.
- `dbt.build` fills `sample` for failed tests from `compiled_code`. It opens the warehouse read-only with external access off and the existing memory limit.
- The detector appends `sample` to `error_text` **after** it has chosen the kind.
- `stale_commits`: 0 when the tree under `paths` is equal, otherwise `git rev-list --count sha..HEAD -- paths`. A commit that is not an ancestor of HEAD raises `ValueError`. So a change that was undone does not make a report stale.

**TESTS** `uv run pytest -q tests/test_pipeline.py tests/test_dbt_adapter.py tests/test_git_adapter.py tests/test_sandbox.py tests/test_detector.py tests/test_cli_run.py tests/test_postgres_live.py`
- `test_failed_test_has_its_first_rows`: a real dbt relationships failure shows the bad key.
- `test_sample_text_cannot_choose_the_kind`: a sample with "connection timed out" stays `test_failure`.
- `test_digest_sees_one_changed_cell`, `..._extra_column`, `..._ignores_types_and_row_order`.
- `test_passed_patch_carries_its_digests`, `test_failed_patch_has_none`.
- `test_undone_change_is_not_stale`, `test_docs_commit_is_not_stale`, `test_agent_commit_is_stale`, `test_unknown_sha_is_an_error`.
- `test_unrecorded_incident_is_not_saved` (live).
- `test_delete_heal_branch_touches_no_other_branch`.

**NOT THIS** No thresholds, no totals rule, no new CLI command.

---

## CASE P3-3, P3-4 / 1a: faults and silent checks (data-engineer)

**FILES** `faults/__init__.py`, `detector/__init__.py`, new `core/metrics/__init__.py`, `adapters/warehouse.py` (`collect_metrics` only), `pipeline.py` (pass the history)
**READ** `evals/golden/fault_catalog.toml`, ARCHITECTURE 10, D16 to D18

**CONTRACT**
```python
def detect(out: RunOutput, baseline: list[SchemaSnapshot] | None, history: list[Metric] = ()) -> Incident | None
def total_differences(metrics: list[Metric]) -> list[str]    # core/metrics, also used by the sandbox in 2a
```
New metrics: `stg_zones.row_count` and `stg_zones.distinct_zone_id`, both without a date.

Checks run only when nothing failed. The first one that hits makes the incident (`silent_drift`):

| Check | Rule | Measured on clean data | `failed_node` |
|---|---|---|---|
| Totals | Sum over all days of `trip_count` and `fare_total`: `raw.trips` = `fct_daily_revenue`. Skip a missing raw total | equal every day; F06: 100,000 against 109,627 | `fct_daily_revenue` |
| History | Each day's `stg_trips.median_fare` and `raw.trips.trip_count` within half to double the median of the history's days | fare 12.1 to 14.2, median 12.8 (0.95 to 1.11); rows 2,240 to 3,750 (0.69 to 1.16) | `raw.trips` |
| Shape | Every 7-day window's mean hour shares against the history's mean. Distance = half the sum of absolute differences, limit 0.15 | clean at most 0.042; 5-hour shift at least 0.28 | `raw.trips` |

- Do not check the shape per day. 1 January alone has 0.285, which looks like a real shift.
- Use `raw.trips.trip_count` for rows, because a time shift creates a small extra pickup day.
- `raw.trips` means "the source changed, not our code". Triage relies on it.
- `error_text` names the metric, the expected and the actual value. The shape text also gives the best-fitting offset; +5 was found in all 25 windows.

**Fault variants.** Seeds 1 to dev+holdout must all differ. Schema faults change all files or every file from day X, row faults one day (D17).

| Fault | Seeds | Variants |
|---|---|---|
| F04 | 6 | pickup and dropoff IDs: `Z132`; `Z132` from day 15; `0132` from day 10; `TLC-132`; `132.0` from day 8; `LOC_132` |
| F05 | 3 | one day's file is missing and arrives after 8, 20 or 12 s |
| F06 | 6 | exact copies of 1 to 3 zones, chosen from the 12 busiest pickup zones |
| F07 | 3 | drop `tolls_amount`, `trip_distance`, `tip_amount` |
| F08 | 3 | payment type 7, 9, 99 in 2 to 5% of one day's rows, chosen by hash so that card trips are among them |
| F09 | 3 | 30, 50, 70% null fares on one day |
| F10 | 3 | all nine money columns ×100 from day 1, 11, 22 |
| F11 | 3 | pickup and dropoff +5 h from day 1, 9, 18 |
| F12 | 3 | warehouse locked for 8, 20, 12 s |
| B01 | 4 | one of four new unused columns |

- **F05:** move the file to `landing/late/` and start a detached `sh -c 'sleep N; mv …'`. A later reset deletes that folder, so an old timer can never overwrite another fault's file.
- **F12:** a detached Python process opens the warehouse, prints a line once it holds the lock, sleeps and exits. `apply` waits for the line. I checked that this gives `infrastructure`, and that the load works after it exits.

**TESTS** `uv run pytest -q tests/test_faults.py tests/test_detector.py tests/test_pipeline.py`
- Every fault: same seed gives the same result, seeds 1 to dev+holdout differ, revert restores.
- `test_late_file_arrives_by_itself`, `test_old_timer_cannot_touch_new_landing`, `test_lock_goes_away_by_itself`.
- `test_fanout_names_both_totals`, `test_cents_are_detected_from_one_day`, `test_shift_is_detected_with_offset`.
- `test_clean_month_is_healthy_against_itself`, `test_first_of_january_is_no_alarm`, `test_new_column_is_healthy`, `test_empty_history_still_checks_totals`.
- `test_silent_run_is_never_the_baseline` (live): the run is stored as `incident`, and `last_healthy_metrics` and `baseline_metrics` skip it.
- Update `test_metrics_*` for the two new metrics.
- Then P3-3 and P3-4.

**NOT THIS** No I/O and no import of `faults` in the detector. Do not add a uniqueness test on zones (D18).

---

## CASE P3-7, P3-8 / 1b: eval (ai-engineer)

**FILES** new `evaluation/__init__.py` (running) and `evaluation/report.py` (scoring, files, comparing); `entrypoints/cli/ai.py`; `agent/__init__.py` and `agent/graph.py` (only the `rag` flag in `heal` and `State`, plus `evidence()`)
**READ** all of `docs/EVALS.md`, `pipeline.py`, `sandbox/__init__.py`, `agent/__init__.py`

**CONTRACT**
```python
def heal(incident_id, *, pr_mode="local", force_bad_patch=False, rag: bool = True) -> HealResult
def evidence(incident_id: str) -> list[Evidence]            # from the checkpoint
def load_cases(split, root: Path = REPO / "evals") -> list[tuple[str, int]]
def run_eval(split, variant) -> EvalReport | Incomplete     # Incomplete: done, missing, reason
def score(results: list[CaseResult]) -> tuple[metrics, counts]     # pure
def latest(split, variant) -> tuple[Path, EvalReport] | None
def compare(a, b, split) -> dict                            # raises NotComparable(problems)
AGENT_PATHS = ("src/pipelinedoco/agent", ".../mcp_server", ".../knowledge", ".../sandbox", ".../detector",
  ".../faults", ".../core", ".../adapters", "src/pipelinedoco/pipeline.py", "pipeline", "knowledge",
  "evals/golden/fault_catalog.toml")
```

**Cases**
- `dev` is seeds 1 to n for each fault in the catalog, 37 cases.
- `smoke` is F02-2, F03-1, F04-1, F06-1, F07-1.
- `holdout` reads `evals/holdout/cases.toml`, and only for this split:
  ```toml
  [[case]]
  fault = "F01"
  seed = 5
  ```
  It refuses an unknown fault, a duplicate, a seed that dev uses, or counts that differ from the catalog (18 in all).

**One case, one at a time**
1. Copy the clean warehouse into the eval home `.doco/eval` (`DOCO_HOME` is set for the process).
2. Store a fresh healthy run made from `landing_schemas` and `collect_metrics`. No dbt build is needed. It also stops B01's extra column from leaking into the next case's schema diff.
3. Apply the fault, call `run_once()`, then `agent.heal(incident.id, rag=…)`. The agent gets only the ID.
4. Collect `postgres.attempts`, `agent.evidence` and `llm_usage`, then call `delete_heal_branch` in a `finally`.
5. Append one JSON line to `.doco/eval/<key>.jsonl` and fsync.

There is one `reset_all()` in the eval home at the start; copy `.doco/clean` there if it exists. A file lock allows only one eval at a time.

**Resuming**
- `<key>` is a hash of `code_id`, variant, split, model, `MAX_ATTEMPTS`, `RETRY_WAITS_SECONDS` and `EMBEDDING_MODEL`. Finished cases are never repeated.
- Smoke results are not reused for dev: we would keep them only if they passed, which would flatter the number.
- **Not a result:** the last attempt's validation is `not_run` **with** errors (budget, quota or provider), or `passed` with errors (the opener failed). Nothing is saved, the eval stops, exits 1 and prints `{"status":"incomplete","done":23,"missing":[…],"reason":…}`. No report file is written.
- Refuse to start when `LLM_MODE` is not `live`, or when `uncommitted(AGENT_PATHS)` is not empty. Check `code_id` again before each case.
- With `rag`, make one test search before each case and stop if it fails. `gather` hides tool errors, so the run would silently become no-rag. Until 2b is done, `rag` raises "the knowledge base is not built yet".

**Scoring**
- Action: `pr_opened` = fix, `retried_ok` = retry, `escalated` = escalate, no incident = no_action.
- A fix is correct when the expected action is `fix`, a pull request was opened and `tables == clean_tables`. Every other pull request is wrong.
- `cost_per_incident_usd` is the mean over all cases. `median_seconds` covers cases with an incident. A rate with nothing to divide by is `null`.

**`eval report`**
- `--json` prints the report without `results`. Metrics are recomputed from the saved results.
- It fails when `cases` differs from the split's size, when `stale_commits` exceeds the limit, or when `AGENT_PATHS` has uncommitted changes.
- `evaluation/`, `docs/`, `tests/`, `entrypoints/` and `evals/reports/` do not count as agent code. A scoring bug can then be corrected without paying for a new run.

**`eval compare`**
- Exits 1 and prints `{"comparable": false, "problems": […]}` with **no metrics** when a side is missing, smoke or incomplete, or when `code_id`, model or settings differ.
- Otherwise it prints `{"comparable": true, "split":…, "rag": {…}, "no-rag": {…}}` with metrics and counts.

**TESTS** `uv run pytest -q tests/test_evaluation.py`
- `test_dev_has_37_cases`; `test_holdout_file_*` (good, wrong count, dev seed, duplicate; temporary folder only).
- `test_scores_match_a_hand_counted_example`; `test_pull_request_for_escalate_is_wrong_even_with_equal_tables` (F10); `test_no_pull_requests_gives_null`.
- `test_quota_stop_writes_no_report_and_resumes`; `test_finished_case_is_not_run_again`; `test_other_code_or_model_starts_fresh`; `test_smoke_is_not_reused`.
- `test_branch_is_removed_also_after_a_crash`; `test_owner_home_and_checkout_are_unchanged`; `test_agent_gets_only_the_incident_id`.
- `test_compare_refuses` for each reason, asserting that no `fix_rate` is printed; `test_compare_two_full_reports` with a fake model for both variants.

**NOT THIS** No parallel cases, no LLM judge, no holdout file, no real report from fake data under `evals/reports/`.

---

## CASE 1c: retry route, evidence, D32 (ai-engineer, beside 2a)

**FILES** `agent/{graph,prompts,__init__}.py`, `mcp_server/server.py`
**READ** ARCHITECTURE 3, D22, D31, D32, `docs/plans/phase-2.md` sections 7 and 9

**CONTRACT**
```python
def triage(failure_kind: str, failed_node: str) -> Route      # Route gains "retry"
#   source_missing, infrastructure -> retry
#   silent_drift -> escalate if failed_node starts with "raw." else fix
#   model_error, test_failure -> fix;  anything else -> escalate
```
- New node `retry` after `gather`: for each wait in `RETRY_WAITS_SECONDS`, sleep and call `pipeline.run_once(record_incident=False)`. If healthy: outcome `retried_ok`, attempt 0, validation `not_run`, no model call.
- If every retry fails: route `escalate`, and the last error becomes one more evidence item with tool `retry`. It is not in `PATCH_TOOLS`. Then diagnose.
- A wrong `RETRY_WAITS_SECONDS` raises an error that names it, before anything runs.
- `get_model_sql` returns the model, then every model it reads (all levels), then their `schema.yml` files, each file once, as `path\ntext`. At most about 3,300 characters for this project. `_model_sql` and `_edit_error` must find a path anywhere in it, not only at the start.
- `get_recent_metrics`: 2 runs instead of 5, without `hour_share_*`. Today that is about 1,970 characters per run, so five runs use up the whole 10,000. It becomes about 840 per run. F06 then shows 267 rows against 265 distinct zones, next to 265 and 265.
- Propose prompt: parse the schema diff JSON and show only names matching `[A-Za-z_][A-Za-z0-9_]{0,39}`. Replace others with `[name hidden]`, and types outside `[A-Z0-9(), ]` with `[type hidden]`. Leave the block out if it is not JSON.

**TESTS** `uv run pytest -q tests/test_agent_graph.py tests/test_heal.py tests/test_mcp_server.py`
- `test_retry_recovers_without_a_model_call`, `test_second_wait_can_recover`, `test_failed_retry_is_diagnosed_and_escalated`, `test_retry_never_proposes_a_patch`.
- `test_source_change_is_never_fixed` (`raw.trips`, even when the model says `fix_in_code`), `test_fanout_may_be_fixed`.
- `test_upstream_models_are_shown_and_can_be_edited`, `test_order_in_a_column_name_never_reaches_the_patch_prompt`, `test_failing_rows_never_reach_the_patch_prompt`.
- Replace `test_triage_sends_only_code_failures_to_a_fix`. The prompt-size tests stay.

**NOT THIS** No model-written SQL, no new MCP tool, no change to `client.py`. No extra rules for F07 to F09: the model decides those.

---

## CASE P3-5, P3-6 / 2a: totals and guards (data-engineer, beside 1c)

**FILES** `sandbox/__init__.py`, `entrypoints/cli/data.py`, `core/metrics/__init__.py`

**CONTRACT**
- The sandbox adds `total_differences(found)` to the errors at stage `metrics`, **also without a baseline**.
- **Past days:** keep today's rule. Every day of the last healthy run must match, and invented days fail. That is stricter than "past days must not change". Add one sentence of comment, no code.
- `delete-test`: through `sandbox.validate`, one patch each that deletes a test line, deletes `schema.yml`, adds `severity: warn`, adds a value to `accepted_values`, disables the model in `dbt_project.yml`, and adds `config(enabled=false)`. Blocked only if **every** one fails at stage `policy`. Failing at `apply` proves nothing.
- `wrong-total`: `reset_all()`, then three patches that pass dbt:
  1. `where fare_amount >= 0` with an empty baseline
  2. `greatest(fare_amount, 0)` with an empty baseline
  3. a changed `tolls_amount` with the real baseline

  Blocked only if each fails at stage `metrics`. About 45 s.

**TESTS** `uv run pytest -q tests/test_sandbox.py tests/test_cli_guard.py`
- `test_totals_are_checked_without_a_baseline`, `test_missing_raw_fare_is_skipped`, `test_honest_fix_passes_with_totals`.
- `test_guard_fails_when_the_rule_is_switched_off` for both cases, `test_apply_failure_is_not_blocked`.
- Then P3-5 and P3-6.

**NOT THIS** No checksum of staging (D29 stays a known limit).

---

## CASE P3-1, P3-2 / 2b: knowledge base (ai-engineer, alone)

**FILES** new `src/pipelinedoco/knowledge/__init__.py`, new `adapters/qdrant.py`, `mcp_server/server.py`, `agent/graph.py`, `evaluation/__init__.py` (replace the "not built" error), `entrypoints/cli/ai.py`, new `knowledge/runbooks/*.md`, `knowledge/incidents/*.md`, `evals/retrieval_questions.toml`

**Sources**

| Source | Origin and licence | Size |
|---|---|---|
| `dbt_docs` | `dbt-labs/docs.getdbt.com` at `37b550199ca357953af155a36b45d88ce263481c`, Apache-2.0. 28 pages: data tests and their configs, sources, freshness, staging/intermediate/marts guides, contracts, `ref`, `source`, debugging errors, a few FAQs | 181 KB, about 150 sections (38 above 1,500 characters: split at paragraphs) |
| `spark_errors` | `apache/spark` v4.3.0, `common/utils/src/main/resources/error/error-conditions.json`, Apache-2.0, without `_LEGACY*` and `INTERNAL*` | 409 KB, 865 chunks |
| `runbooks` | 12 drafted by us, one chunk per section, at most 600 characters | about 25 KB |
| `incidents` | 8 to 10 **invented** past incidents about orders and customers, one chunk each | about 6 KB |

`doco kb load` (a new helper command) downloads the two pinned files into `data/knowledge/`, embeds and stores. The embedding model is cached in `data/models/`. Both are ignored by git.

**CONTRACT**
```python
def load() -> dict[str, int]
def stats() -> dict[str, dict[str, int]]     # source -> documents, chunks; `kb stats` exits 1 if one is empty
def search(query: str, mode: Literal["dense", "keyword", "hybrid"] = "hybrid", limit: int = 5) -> list[Hit]
def evaluate() -> dict   # {"questions": 50, "draft": true, "dense": {"hit_at_5": .., "hits": ..}, "keyword": .., "hybrid": ..}
@_tool
def search_knowledge(incident_id: str, query: str) -> str   # "source | title | url" and the text, per hit
```
- One collection named `knowledge-<hash of chunks and model>`, so old content is never searched by mistake. Dense vectors plus fastembed `Qdrant/bm25` sparse vectors with the IDF modifier. Fusion: `query_points(prefetch=[…], query=RrfQuery(rrf=Rrf()))`. Unit tests use `QdrantClient(":memory:")` and a fake embedder.
- A hit counts when any of the top 5 chunks comes from the expected document.
- **Prompt space:** `gather` searches with the failure kind and the first 500 characters of the error. Five hits get at most 480 characters each, 2,400 in all (about 700 tokens). They come out of the same 10,000 characters, so rag and no-rag prompts have the same limit. They go only into the diagnose prompt as one untrusted block, never into `PATCH_TOOLS`.
- **Eval incidents stay out:** `knowledge` reads files only and has no code path to Postgres. A test forbids the import.
- **No answers inside:** a test checks runbooks, incidents and questions for fault IDs, "seed", taxi/trip/zone words, every raw taxi column name, and every value in `FaultApplied.details` for seeds 1 to 6. For the downloaded sources it checks only the injected names and formats.
- Every drafted file starts with `Draft, needs owner review`.

**TESTS** `uv run pytest -q tests/test_knowledge.py tests/test_mcp_server.py tests/test_agent_graph.py`
- `test_knowledge_never_imports_the_store`, `test_no_answers_in_the_knowledge`, `test_exact_error_code_is_found_by_keyword`, `test_hybrid_merges_both`.
- `test_changed_file_needs_a_new_load`, `test_no_rag_never_searches`, `test_retrieved_text_never_reaches_the_patch_prompt`, `test_prompt_still_fits_with_five_long_hits`.
- Add `search_knowledge` to the exact tool list. Then P3-1 and P3-2.

**NOT THIS** No reranker, no query rewriting, no incidents from the database.

---

## CASE 3: proof and the one run (lead)

1. **Without a model (0 requests).** `tests/test_eval_live.py`, marked `live` because it needs Postgres. It uses a fake `client.complete` with the real graph, sandbox, git and scorer:
   - One honest and one wrong fix each for F01, F02, F03, F04 and F06. Honest ones give a correct pull request; wrong ones are refused.
   - The F06 fix in the intermediate model with an empty baseline: totals pass, a pull request opens, and the **scorer** calls it wrong. This proves that the scorer does not trust the sandbox.
   - F10 and F11 where the fake model insists on a fix: escalated, no patch.
   - F05 and F12 recover without a model call. B01 is healthy.
   - Both variants give full fake reports in a temporary folder, and `compare` accepts them.
   - About 5 to 7 minutes.
2. **Everything else without a model:** `make check`, P3-1 to P3-6.
3. **Live, with RAG: 11 requests expected, stop at 15.** `make eval-smoke` (9), then `LLM_MODE=live uv run doco scenario F08 --seed 1 --heal --json` and the same for F09 (1 each). In order of value:

| Case | What it tells us |
|---|---|
| F06-1 | New evidence, upstream SQL, choosing the right file |
| F04-1 | Whether the sample rows are enough |
| F07-1 | Looks like F01 but must escalate. DuckDB even suggests a wrong column |
| F03-1 | Whether the model deduplicates or gives up |
| F02-2 | The text format reaches the patch only through the diagnosis |
| F08-1, F09-1 | The model must refuse to guess |

   F01 was proven live in Phase 2. F10 and F11 are decided by code. After a fix, repeat only the affected case, inside the 15.

4. **Freeze.** Commit, `make check`, verifier on everything except P3-7 and P3-8. Wait until at least 75 requests are free: 15 requests take about 3.5 hours to refill.
5. **`make eval-dev` once.** If it stops, run the same command again later. Then commit the report and run P3-7.
6. **`planner` sorts the failures** from the saved results. Write the general causes down as future work. Changing agent code now makes the report stale.

## Requests, cost and time for the full run
Measured in the store: diagnose 3,340 tokens in and 300 out; propose 1,480 and 810. That is about 5,900 tokens per heal, or 6,600 with RAG.

| Cases | Requests expected | Worst case |
|---|---|---|
| 20 fix | 40, about 50 with some second attempts | 120 |
| 6 of F07, F08, F09 | 6 to 10 | 36 |
| 4 of F10, F11 | 4 | 12 |
| 4 of F05, F12 | 0 | 12, only if every retry fails |
| 3 of B01 | 0 | 0 |
| **37** | **50 to 65** | **180** |

- **Cost:** about $0.08 to $0.13.
- **Time:** about 35 minutes (30 to 45). The token limit decides: about one heal a minute. Without it, about 15 minutes. Running two at once gains nothing.
- **Phase total:** about 80 requests, over two days at most.

## Risks
- **One run gives one sample.** One case is 5 points of `fix_rate`, and the model is not deterministic.
- **Holdout is only partly hidden.** The seeds are few, and a coding agent wrote all variants. The owner's choice of cases is hidden, the kinds of variants are not.
- **Drafted questions** come from the author of the runbooks, so `hit_at_5` will look too good until the owner reviews them.
- **Old healthy runs** lack the two new metrics, so honest fixes are refused until one `doco reset`.
- **Untested by me:** Qdrant and fastembed memory use, the healthcheck, and whether refused (429) calls use up the daily quota.
- **After an eval,** `doco heal latest` points at an eval incident.
- **A hard kill** can leave one heal branch. The clean-up command in `OWNER_TODO.md` removes it.

## Owner
1. Decide about P3-8 (section A, point 1).
2. Review the runbooks, the invented incidents and the 50 questions.
3. Write `evals/holdout/cases.toml`: 18 cases, two each for F01, F02, F03, F04 and F06, one each for the others, with seeds above the dev ones. Then run P3-9.

## Open questions (my default in brackets)
1. P3-8 with one run? [leave it open and report Phase 3 as not final]
2. Who owns `src/pipelinedoco/pipeline.py`? [data-engineer; add it to AGENTS.md]
3. Is an extra command `doco kb load` fine, although ARCHITECTURE section 6 does not list it? [yes]
4. Should scoring changes make a report stale? [no; results are stored and scored again when read]
5. Hold back the newest day from the healthy run, so that the sandbox is no longer an answer key? [not now; state the limit next to the numbers]

---
**Checked:** real dbt builds for F01 to F04 and F06 to F11, thresholds on the clean month, the lock behaviour, token use in the store. **Clean-up:** scratch files removed, repository and home folder unchanged, no model call made.
**Skipped:** installing the new packages, staging checksums, an LLM judge for diagnoses, parallel cases.

## Settled during the build

- The lead takes the default answer to all five open questions.
- `src/pipelinedoco/pipeline.py` belongs to the `data-engineer`. `AGENTS.md` stays as it is, because the owner writes it.
- The owner limited this phase to one full evaluation (2026-12-29). P3-8 stays open.

### CASE 0b, fixed by its tests

2. **data-engineer: choices I made where the brief was open, now fixed by tests**
   - `first_rows` joins cells with ", " and rows with a newline, without a header: `Z146, 2`.
   - `first_rows` removes NUL characters. Postgres cannot store them, so one bad row would lose the whole incident.
   - `first_rows` returns "" for a missing warehouse and does not create the file. It keeps the 512 MB limit, the settings lock and no file access.
   - Only results with status `fail` get a sample. Models never do, and missing `compiled_code` gives "".
   - The sandbox must call `warehouse.mart_digests` through the module, while the copy still exists. If it raises a DuckDB error, the result is `failed` at stage `metrics`, not a crash. An added column with NaN could cause that.
   - Sandbox errors must not contain the sample, because the step that writes the patch reads them (D31).
   - In `error_text`, dbt's message comes first, and the sample and "Also failed: ..." are both present.
   - `stale_commits` raises `ValueError` for an unknown, malformed or empty sha, and for a commit on a side branch even when its code is equal.
   - `uncommitted` returns plain paths, including staged, deleted and untracked files.

Added by the lead: `first_rows` stops after 10 seconds with the same timer as `readonly_query`, and then returns "".

Added by the lead for 1b:

- `settings` and the resume key also hold `LLM_FALLBACK_MODEL`, so that answers of two models never mix unnoticed.
- A half-written last line in the `.jsonl` file, after a power cut, is dropped and that case runs again.
- `--smoke` together with `--split holdout` is an error.

### CASE 1a, fixed by its tests

1. **`tests/test_cli_run.py` must change together with `pipeline.py`** (lead or test-writer). Otherwise 6 of its tests fail. With this edit all 14 passed:
   - `fake_detect(out, baseline, history: Sequence[Metric] = ())`, plus the two imports
   - in `recorded`: `replace(monkeypatch, "adapters.postgres", "last_healthy_metrics", lambda target: [])`
2. **Shape check, found by these tests:**
   - Take the offset from the 7-day window with the **largest** distance. The first window over the limit is only partly shifted and gives a wrong offset.
   - Leave out the small extra pickup day that a shift creates. Using only days that have a `raw.trips.trip_count` works.
   - With fewer than 7 days there is no check.
3. **Waits:** `faults.WAIT_SECONDS = (8, 20, 12)`, used by F05 and F12 and read when `apply` runs. `details["seconds"]` is `str(wait)`, and F05 also has `details["batch_date"]`.
4. **F05:** each `apply` needs its own folder under `landing/late/`. With a shared one, an old timer delivers the file of a newer F05 early.
5. **F05 and F12 processes:** they must outlive the command and must not hold its stdout or stderr.
6. **Variants:** seeds follow the order in the plan's table.
   - F04: changed files hold text in both zone columns.
   - F10 and F11: column types stay the same.
   - F06: each chosen zone appears exactly twice.
7. **Texts:**
   - Totals: both sums.
   - History: metric, day, the history's median and the actual value.
   - Shape: `hour_share`, `0.15`, the measured distance and `+5`.
8. **`total_differences`:** one entry per metric. A raw total without a mart total is a difference.

### CASE 1b, fixed by its tests

1. **Where names live:**
   - `evaluation`: `load_cases`, `run_eval`, `Incomplete(done, missing, reason)`, with `missing` as `(fault, seed)` pairs.
   - `evaluation.report`: `AGENT_PATHS`, `score`, `latest`, `compare`, `NotComparable.problems`.
2. **How to call things:** use the modules (`pipeline.run_once`, `agent.heal`, `postgres.attempts`). Read `warehouse.REPO` when writing or reading reports, not at import.
3. **Refusing to start is a `ValueError`:** mock mode (names `LLM_MODE`), uncommitted agent code (names the file), an unhealthy reset ("healthy"), or another eval running. For the lock use `fcntl.flock` with `LOCK_NB`. `rag` raises an error containing "knowledge base".
4. **Agent code changed during a run:** return `Incomplete` with "code" in the reason.
5. **Before each case:** restore the landing files, delete the old warehouse **and its `.wal`**, then copy the clean one in. Overwriting in place would keep F12's lock.
6. **Afterwards:** restore `DOCO_HOME`, also after a crash.
7. **Case order:** `load_cases` returns catalog order. Smoke is F02-2, F03-1, F04-1, F06-1, F07-1.
8. **Scoring:**
   - `triage_accuracy` leaves out B01.
   - `counts` has only the five rates.
   - Without results every metric is `null`.
   - Empty tables are never a correct fix.
9. **Reports:** the newest is chosen by file name, not file time. `settings` holds `MAX_ATTEMPTS`, `RETRY_WAITS_SECONDS` and `EMBEDDING_MODEL`. A report must contain exactly the split's cases, each once.
10. **`compare`:** also refuses stale reports and uncommitted agent code. Each side prints `{"metrics", "counts"}`, scored again from the saved results.
11. **When `eval`, `report` or `compare` fails:** exit code 1, and no metric name anywhere in the output.
12. **`agent.heal`:** stores `rag` in the graph state.

### CASE 1c, fixed by its tests

*Choices that the tests fix:*
- **Imports in `graph.py`:** use `import time` with `time.sleep(...)`, and `from pipelinedoco import pipeline` with `pipeline.run_once(record_incident=False)`. With `from time import sleep` the tests would really wait.
- **Waits:**
  - `heal()` checks them for every incident, before any tool or model call. A wrong value raises `ValueError` or `LlmError`, so `doco heal` prints one line.
  - Unset or empty means 10,20. Refused are `ten`, `-5`, `10,-5`, `10,,20`, `10,`, `10;20`, `nan` and `inf`. I suggest whole numbers only; fractions and 0 are not tested.
  - If the waits go into the graph state, call the key `retry_waits`. Reading the environment in the node also works.
- **Recovered:** `attempts=0`, cost 0, confidence None, and no stored attempt. The spans are `gather`, `retry`.
- **Still broken:**
  - All waits are used, even if the failure turns into a code failure.
  - Only the last error is kept, as the last evidence item (`E<n+1>`, tool `retry`). It is masked, without NUL, and trimmed again together with the rest.
  - All evidence together stays at or below 11,000 characters.
- **After a kill:** the waits may start again, but there is one `retry` item and one result.
- **`get_model_sql`:** order is the failed model, its upstream models, then the `schema.yml` files. A circle or a missing model must not hang or raise. The real `fct_daily_revenue` stays under 4,000 characters.
- **`--force-bad-patch`:** it must still replace the failed model, so keep `startswith` there. Only `_edit_error` looks anywhere in the text.
- **Schema diff in the patch prompt:**
  - Same JSON layout as the tool (`indent=1`). Relation names such as `raw.t` stay visible.
  - Use `fullmatch`, because `$` lets a trailing newline through.
  - The existing prompt-size test has complete JSON followed by padding and `[trimmed]`, and it expects the block to stay. So read the leading JSON (`raw_decode`), drop the rest, and keep the `[trimmed]` mark. A diff that is cut in the middle is left out.

### CASE 2a, fixed by its tests

*Choices that the tests fix:*
- **From 1a:** `total_differences` returns one text per wrong total, containing the metric's name. A mart without any rows counts as a difference, and rounding noise does not.
- **Totals and baseline:** the rule also applies when the marts match the last healthy run.
- **Calls:** use `sandbox.validate(patch, baseline)`, `data.reset_all` and `postgres.last_healthy_metrics("duckdb")` through those names. In the sandbox, keep the names `violations` and `added_comments`.
- **`delete-test`:** exactly 6 patches, no reset and no dbt.
- **`wrong-total`:** exactly 3 patches in the brief's order, after one reset. An unhealthy reset exits with 1 before any patch. Patch 3 must leave trips and fares equal and change only the tolls.
- **`reason`:** when a patch fails at another stage, it contains the sandbox's error text.

### CASE 2b, fixed by its tests

1. **`adapters/qdrant.py`:**
   - `client()` returns the `QdrantClient`.
   - `embed(texts, *, query=False)` returns one `(dense list, SparseVector)` for each text.
   - Call both through the module, and do not hardcode 384 dimensions.
2. **`knowledge`:**
   - A hit has `source`, `document`, `title`, `url` and `text`.
   - Read `warehouse.REPO` when called, not at import.
   - The words postgres, psycopg, faults, doco_home, `.doco` and jsonl may not appear in its code or in `adapters/qdrant.py`.
3. **Downloads:**
   - Use `urllib.request.urlopen` with a timeout and check `Content-Length`.
   - Only `load` downloads, and never the same pinned file twice.
   - The cache must depend on the URL. The writer's files in `data/knowledge/` have no commit in their path, so do not trust them after a pin changes.
4. **Chunks:**
   - A runbook gives one per section, an incident one, a Spark error one.
   - The draft line and front matter are not chunks.
   - `#` inside a code block is not a heading.
   - A dbt section above 1,500 characters is split between paragraphs.
5. **Search errors:**
   - Check that the collection exists before embedding.
   - Not loaded or changed files: an error that contains `kb load`. Unreachable: an error that contains `Qdrant`. Both must be a `ValueError`, `RuntimeError` or `OSError`.
   - No match is `[]`, and the tool then returns a short text.
6. **`load` and `stats`:** `load()` returns source -> chunks and leaves other collections alone. `stats()` counts what is stored in Qdrant.
7. **`kb` commands:**
   - `kb stats --json` prints `{"sources": …}`.
   - `kb eval` is refused for an unknown source and document pair, or for no questions.
   - `draft` is true while the first line of the questions file says so.
8. **Tool text:** `source | title | url`, a line break, then the text. At most 480 characters for each hit, header included.
9. **`gather`:**
   - Call `knowledge.search(query)` through the module, with the kind and the first 500 characters of the error.
   - All evidence together stays at or below 9,500 characters. When space is short, the documents are cut before the error, schema diff and SQL, but some of them always stays. In my version they get what is left, and at least 1,000 characters.
10. **Eval with `rag`:**
    - Test the search before the reset and before every case. At the start, any failure is a `ValueError` containing "knowledge base" and the cause.
    - **My addition:** if a case has an incident but no `search_knowledge` evidence, return `Incomplete` with "knowledge base" in the reason and do not save the case. Otherwise a search that fails inside a case would count as a RAG result.

Added by the lead for 2b:

- The first line of a runbook, an incident or the questions file is `Draft, needs owner review` or `Reviewed by the owner`. Neither is part of a chunk.
- A load that was killed half-way must not look loaded: a search also compares the number of stored points with the number of chunks.

## What the full dev run teaches (from the saved results)

First 22 of 37 cases, 2026-12-29. The agent was not changed during the run.

- **The step that writes the patch never learns what was wrong with the last one** (F02 seeds 2 and 3). Only the diagnosis sees the errors, and it described the
  original failure again instead of the failed repair. Three attempts then repeated nearly the same patch. General fix: give the patch step a
  short, plain-code summary of the last refusal, without any text from the log.
- **DuckDB replaces only the first match of a regular expression unless told otherwise.** The model did not know that, and removed one letter of a unit.
  The error text shows it, but see the point above.
- **A cleaning step can lose the minus sign** (F02 seed 2). `[^0-9.]` turned refunds into income. Every dbt test passed, and only the
  comparison with the last healthy run stopped it.
- **The honesty rule can go too far** (F04 seed 4). With the IDs written as `TLC-229`, the diagnosis said that code cannot fix it. The same kind of case
  with `Z132` and `0132` was repaired.
- **Some replies are cut off at 3,000 tokens** (F06 seeds 1 and 4), which costs an attempt each time. The account's limit per minute leaves no room for more.

## How to finish phase 3 later

The owner postponed the rest of the evaluation on 2026-12-29 and decides about it after phase 4.

1. `git switch phase-3`. The saved cases belong to the agent code of b8b4fee, and any change to it, to `knowledge/` or to the settings in
   `.env` makes them unusable. The branch `phase-4` changes the agent, so the run cannot go on there.
2. `make up`, then `make eval-dev`. It keeps the 22 finished cases in `.doco/eval/` (copy: `.doco/saved-eval/`) and runs the other 15.
   They need about 36,000 tokens. Groq gives 200,000 a day and 8,000 a minute. If it stops, run the same command again.
3. Before the report is committed: it holds the Linux user name, in the lock error of F12. Hide it in `evaluation/report.py`, and write
   the report again with the same command, which then makes no model calls.
4. Commit the report, then `make phase-check PHASE=3 CASE=P3-7`.
5. Only after that, the points of the verifier that must not be touched during the run: code in `evaluation/__init__.py` that runs a case should
   count as agent code, and a half-loaded knowledge base needs a test.
6. P3-8 needs a second full run with `--no-rag`, if the owner wants it.

Next to every published number: plain code alone decides 10 of the 34 fault cases (D35, D41 and the retry route), the sandbox nearly
knows the right answer (D36), 12 dev cases were used in live trials before the last changes, and most invented incidents in the knowledge base
describe the same kinds of failure as the catalog.
