# Phase 1: A pipeline you can break

**Result:** one command breaks the pipeline, and a complete incident record appears.

**Read first:** `ARCHITECTURE.md` sections 4 to 7. Use section 10 only for which metrics to store.

## Owner tasks

- [ ] Install Docker, `uv` and Claude Code
- [ ] Read `evals/golden/fault_catalog.toml` and correct any label you disagree with
- [ ] Create a Databricks Free Edition account and put its values in `.env` (needed only for P1-7)
- [ ] At the end, explain each model and fault out loud without notes (P1-8)

## Build order

1. Project setup: `pyproject.toml`, `src/pipelinedoco` layout, shared types in `core/contracts.py`, Ruff, mypy, pytest, `docker-compose.yml` with Postgres
2. Data loader: download one month of taxi trips and the zone file, sample with a fixed seed, split into daily batches
3. dbt project on DuckDB with the six models, plus `unique`, `not_null`, `relationships` and `accepted_values` tests
4. `doco reset` and `doco run`, which save the run, its schema snapshot and its metrics (P1-1)
5. Fault injector with a common interface: `apply(seed)` and `revert()`
6. Detector: read dbt's `run_results.json` and the schema snapshot, then create the incident (P1-2 to P1-5)
7. Clean reset after any fault (P1-6)
8. Databricks target using the same models (P1-7)

## Design notes

- Each seed changes something real, such as which column is renamed or which day is duplicated.
- Save metrics from the first healthy run on. Phase 3 needs that history.
- Compute the schema diff against the last healthy run, not the last run.
- Cache the downloaded data. Commit the download script, not the data.

## Not in this phase

LLM calls, the agent, Kafka, the API and the dashboard.
