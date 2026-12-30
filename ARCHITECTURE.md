# PipelineDoco architecture

## 1. Purpose

Data pipelines fail in two ways. A loud failure stops the job. A silent failure lets the job pass while the numbers are wrong. PipelineDoco handles both: it detects the problem, decides whether to retry, fix or escalate, and proposes tested fixes as pull requests.

**Goals**

- Correct fixes for common, code-fixable failures, measured on a fixed test set
- Detection of silent failures, which most similar projects leave out
- A wrong fix is treated as worse than no fix

**Not goals**

- Merging without a human
- Inventing missing source data
- Supporting every orchestrator or warehouse

## 2. System overview

```mermaid
flowchart TB
    subgraph data["Data plane"]
        SRC["Trip data by day"] --> RAW[("Raw tables")]
        RAW --> DBT["dbt project"]
        DBT --> MART[("Marts")]
    end

    subgraph control["Control plane"]
        DET["Detector"] --> INC[("Incident store")]
        INC --> Q["Job queue"]
        Q --> AGENT["Healing agent"]
        AGENT --> SBX["Sandbox validator"]
        SBX --> PR["Pull request"]
    end

    subgraph know["Knowledge"]
        MCP["Read-only MCP server"]
        KB[("Qdrant")]
        TRI["Triage model"]
    end

    DBT --> DET
    MART --> DET
    AGENT --> MCP
    MCP --> KB
    MCP --> RAW
    AGENT --> TRI
    PR --> HUMAN["Human review"]
    INC --> UI["API and dashboard"]
```

The data plane never depends on the control plane. If the agent is down, the pipeline still runs and incidents still get recorded.

## 3. Healing flow

```mermaid
flowchart TB
    A["Incident created"] --> D["Gather evidence"]
    D --> B{"Triage"}
    B -->|retry| C["Rerun with backoff"]
    C -->|recovered| R["Done, no code change"]
    C -->|still failing| E["Diagnose cause"]
    B -->|fix or escalate| E
    E --> K{"Safe to fix in code?"}
    K -->|no| H["Escalate with diagnosis"]
    K -->|yes| F["Propose patch"]
    F --> G{"Policy and sandbox checks"}
    G -->|pass| P["Open pull request"]
    G -->|fail, tries left| E
    G -->|fail, no tries left| H
```

This is a LangGraph graph with a Postgres checkpointer, so a run can resume after a crash. State holds the incident ID, evidence, diagnosis, patch, attempt count and cost so far. The limit is three attempts per incident.

Every escalation includes a diagnosis, so the reviewer starts with a likely cause.

Triage can be wrong, so the diagnosis step may change `fix` to `escalate`. It can never change `escalate` to `fix`. A failed retry follows the same path and is fixed only if the cause is clearly in the code.

## 4. Components

| Component | Job | Technology | Phase |
|---|---|---|---|
| Pipeline | Turn raw trips into revenue tables | dbt, DuckDB, then Databricks | 1 |
| Fault injector | Break the pipeline in a known, reversible way | Python | 1 |
| Detector | Turn failures and odd metrics into incidents | Python | 1, 3 |
| Incident store | Keep incidents, runs, attempts and metrics | Postgres | 1 |
| MCP server | Give the agent read-only evidence tools | MCP Python SDK | 2 |
| Healing agent | Diagnose and propose a patch | LangGraph | 2 |
| Sandbox validator | Test a patch on copied data | git worktree, dbt | 2 |
| PR opener | Push a branch and open the pull request | GitHub API | 2 |
| Knowledge base | Find relevant docs, runbooks and incidents | Qdrant hybrid search | 3 |
| Eval runner | Score the agent on known failures | pytest, DeepEval | 3 |
| Triage model | Choose retry, fix or escalate | scikit-learn, Transformers, MLflow | 4 |
| API and worker | Accept work and run it in the background | FastAPI, Celery, Redis | 5 |
| Dashboard | Show incidents, agent steps and results | Next.js, TypeScript | 5 |
| Streaming input | Feed trip events continuously | Kafka API | 5 |
| Cloud | Run and monitor all of it | Terraform, Google Cloud Run | 5 |

## 5. Repository layout

```text
.
├── CLAUDE.md  AGENTS.md  ARCHITECTURE.md  PROMPTS.md
├── .claude/               agents/ (the build team), skills/, settings.json
├── Makefile
├── docs/
│   ├── PROGRESS.md  DECISIONS.md  EVALS.md
│   └── phases/            phase-1.md to phase-5.md, cases.toml
├── pipeline/              dbt project (models, tests, macros)
├── src/pipelinedoco/
│   ├── core/              contracts.py (shared types), policies, metrics
│   ├── adapters/          dbt, warehouse, postgres, kafka, llm, qdrant, mlflow, github
│   ├── faults/            fault injector
│   ├── detector/          incidents and silent-failure checks
│   ├── sandbox/           patch validation on copied data
│   ├── agent/             graph, nodes, prompts
│   ├── mcp_server/        read-only tools
│   ├── knowledge/         ingestion and retrieval
│   ├── evaluation/        eval runner, scoring, reports
│   ├── triage/            dataset, training, inference
│   ├── drift/             drift checks
│   └── entrypoints/       cli/ (one module per area), api, worker
├── knowledge/             runbooks and incident notes (Markdown)
├── evals/
│   ├── golden/            fault catalog and dev cases (owner only)
│   ├── holdout/           hidden cases (owner only)
│   └── reports/           one JSON report per eval run
├── web/                   Next.js dashboard
├── infra/                 Terraform
├── scripts/               phase_check.py
└── tests/
```

**dbt models:** `stg_trips`, `stg_zones` → `int_trips_enriched` → `fct_daily_revenue`, `fct_zone_demand`, `dim_zones`.

**Data:** one month of NYC yellow taxi trips, sampled to about 100,000 rows and loaded as one batch per day. Earlier days give the detector a history to compare against.

## 6. Command-line contract

The acceptance cases call these commands. With `--json`, each prints one JSON object to stdout and nothing else. Logs go to stderr.

| Command | Purpose | Main JSON fields |
|---|---|---|
| `doco reset` | Restore clean data and models | `status` |
| `doco run [--target duckdb\|databricks]` | Run the pipeline and detector | `status` (`healthy` or `incident`), `incident_id` |
| `doco inject <FAULT> --seed N` | Apply one fault | `fault`, `applied` |
| `doco scenario <FAULT> --seed N [--heal]` | Reset, inject, run and optionally heal | `incident_raised`, `failure_kind`, `outcome`, `validation`, `attempts` |
| `doco incidents --latest --validate` | Show an incident and check it is complete | `incident_id`, `missing_fields` |
| `doco heal <ID\|latest>` | Run the agent on one incident | `outcome`, `validation`, `attempts`, `cost_usd` |
| `doco mcp-check` | List the MCP tools | `tools`, `write_tools` |
| `doco guard-check --case <NAME>` | Attack one guardrail | `case`, `blocked`, `reason` |
| `doco kb stats` / `doco kb eval` | Inspect and score retrieval | `sources`, `hit_at_5` |
| `doco eval --split dev [--no-rag] [--smoke]` | Run the agent eval and save a report | see `docs/EVALS.md` |
| `doco eval report` / `doco eval compare` | Read saved reports without new LLM calls | see `docs/EVALS.md` |
| `doco dataset stats` | Check the triage dataset | `examples`, `leakage` |
| `doco triage-eval report` | Compare the triage models | `models`, `unseen_project`, `unseen_fault_types` |
| `doco model show --alias champion` | Show the model in use | `name`, `version` |
| `doco drift check` | Test drift detection | `drift_detected` |
| `doco smoke <NAME> --base-url URL` | Test a running deployment | differs by test |

**Options the acceptance cases use**

| Option | Meaning |
|---|---|
| `--pr-mode local\|github` | `local` is the default and writes the branch and description to disk. `github` opens a real pull request. Results include `pr_mode`, so a local run is never mistaken for a real one |
| `--force-bad-patch` | Replace the agent's patch with a broken one, to test the attempt limit |
| `--triage-down` | Make the triage model unavailable, to test the fallback |
| `--source files\|kafka` | Where the batch comes from. `files` is the default |
| `--variant`, `--max-stale-commits` | Which saved eval report to read, and how old it may be |
| `--simulate none\|shifted` | Which data the drift check sees |

**Smoke tests:** `health` (`status`), `heal` (`accepted_status`, `outcome`), `auth` (`anonymous_status`, `cross_user_blocked`), `load --incidents N` (`submitted`, `lost`) and `budget` (`live_calls_after_limit`, `replay_labeled`).

**Exit codes:** `0` the command did its job, `1` it failed. For `run`, `2` means it worked and raised an incident. `scenario` exits `0` when it completes, whatever the outcome.

**Values**

- `failure_kind`: `model_error`, `test_failure`, `source_missing`, `infrastructure`, `silent_drift`
- `outcome`: `pr_opened`, `retried_ok`, `escalated`, `no_action`
- `validation`: `passed`, `failed`, `not_run`

## 7. Data model

| Table | Key columns |
|---|---|
| `pipeline_runs` | `id`, `target`, `started_at`, `finished_at`, `status`, `git_sha` |
| `run_metrics` | `run_id`, `model`, `metric`, `value`, `batch_date` |
| `schema_snapshots` | `run_id`, `relation`, `columns` (jsonb) |
| `incidents` | `id`, `run_id`, `failure_kind`, `failed_node`, `error_text`, `schema_diff` (jsonb), `status`, `created_at` |
| `heal_attempts` | `id`, `incident_id`, `attempt_no`, `diagnosis`, `patch`, `validation` (jsonb), `cost_usd`, `trace_id` |
| `heal_results` | `incident_id`, `outcome`, `pr_url`, `confidence`, `finished_at` |
| `users` | Managed by Supabase Auth (Phase 5) |

An incident is complete when `failure_kind`, `failed_node`, `error_text`, `schema_diff` and `run_id` are all present. For a silent failure, `error_text` names the metric and shows the expected and actual values.

Healing is idempotent: a second request for an incident that is already being healed returns the existing run.

## 8. MCP tools

All tools are read-only. Every call carries its own `incident_id`, because the current MCP protocol is stateless and must not depend on session data.

| Tool | Returns |
|---|---|
| `get_incident` | The incident record |
| `get_run_log` | The failed step's log, trimmed and masked |
| `get_schema_diff` | Column changes since the last healthy run |
| `get_lineage` | Upstream and downstream models |
| `get_model_sql` | One model's SQL and its tests |
| `get_recent_metrics` | Row counts and totals for recent runs |
| `run_readonly_sql` | Up to 50 rows from one `SELECT` |
| `search_knowledge` | Matching documents with source links (Phase 3) |

There is no tool for writing files, running shell commands or calling GitHub. The agent returns a patch as text, and plain code does the rest.

## 9. Guardrails

| Risk | Control | Enforced by |
|---|---|---|
| Agent changes production | Read-only database role; `SELECT`-only SQL check | Database and `sqlglot` parser |
| Patch touches the wrong files | Only `pipeline/models/**` may change; at most 60 changed lines | Patch policy |
| Patch cheats by weakening tests | Reject any removed, disabled or loosened test | Patch policy |
| Fix passes but numbers are wrong | Totals must match the source; past days must not change | Sandbox validator |
| Instructions hidden in logs or data | Mark tool output as untrusted; no write tools to hijack; policy checks run outside the model | Agent and design |
| Endless retries | Three attempts, then escalate | Graph |
| Runaway cost | A limit per incident and per day | LLM client |
| Unsupported claims | A diagnosis must cite evidence it retrieved | Output schema check |

The controls that matter most are plain code, not prompts. A prompt asks the model to behave, while a policy check stops it.

## 10. Detecting silent failures

After every run the detector records metrics per model and applies three checks:

1. **Source to mart:** trip counts and fare totals in the mart must equal the raw data after known filters. This catches a join that multiplies rows.
2. **Against history:** the daily median fare and row count must stay inside a range based on recent runs. This catches fares that arrive in cents instead of dollars.
3. **Shape of the day:** the share of trips by hour must be close to the usual pattern. This catches a timezone change that leaves every total intact.

Tune the thresholds on clean data first. The benign cases in the eval measure false alarms.

## 11. Knowledge base

| Source | Chunking |
|---|---|
| dbt documentation | By heading |
| Spark named error conditions | One chunk per error |
| Runbooks (written for this project) | One chunk per runbook section |
| Resolved incidents | One chunk per incident |

Search is hybrid: dense vectors for meaning, plus sparse keyword vectors for exact strings such as column names and error codes. Results are merged with reciprocal rank fusion, and the top 5 go to the agent.

Lineage, schemas, metrics and logs are never embedded. They change constantly, so the agent reads them live through MCP.

Incidents created from eval cases never enter the knowledge base. Otherwise the agent could look up the answer.

## 12. Triage model

The model reads the failure kind, a cleaned error message and the schema diff, and chooses `retry`, `fix` or `escalate`. Three options are compared:

1. TF-IDF with logistic regression
2. A prompted LLM
3. A fine-tuned small model

The best option on unseen data becomes `champion` in the MLflow registry, even if it is the simplest one. If the model is unavailable or its confidence is low, the system uses the prompted LLM.

## 13. LLM access and cost

One client wraps every provider: Groq first, Amazon Bedrock as fallback. Model names come from the environment, so changing a model needs no code change.

- `LLM_MODE=mock` replays recorded responses in unit tests.
- Every call records tokens, cost, latency and trace ID.
- `MAX_COST_PER_INCIDENT_USD` stops one incident. `DAILY_LLM_BUDGET_USD` stops the system.

## 14. Observability and MLOps

- **Langfuse:** one trace per incident, with every node and tool call
- **Prometheus and Grafana:** queue depth, time to pull request, outcomes, cost and API latency
- **MLflow:** triage experiments, model versions and the `champion` alias
- **DVC:** versions of the triage dataset
- **Drift:** compare the mix and content of recent incidents with the training data

## 15. API and dashboard

| Route | Purpose |
|---|---|
| `GET /api/health` | Health check |
| `POST /api/demo/break` | Inject a fault in the demo pipeline, returns `202` |
| `POST /api/incidents/{id}/heal` | Queue a healing run, returns `202` |
| `GET /api/incidents` | List incidents |
| `GET /api/incidents/{id}` | One incident with its attempts |
| `GET /api/incidents/{id}/events` | Live agent steps over server-sent events |
| `GET /api/metrics/summary` | Fix rate, wrong-fix rate and cost |

The dashboard has three screens: an incident list, an incident page (timeline, evidence, diff, validation result) and an eval page.

**The public demo needs limits,** because each click costs money. Use a rate limit per user and the daily budget. When the budget is used up, show a recorded run that is clearly labeled as a recording.

## 16. Cloud

Google Cloud, managed with Terraform:

- One Cloud Run service with four containers that talk over localhost, as on a laptop: web app, API, worker and Redis. Images are in Artifact Registry
- Only the web app can be reached from the internet, over the HTTPS address that Google provides. It forwards `/api/*` to the API
- One instance at most, because Redis and the visitors' copies of the data live inside it. Without visitors it stops, and the next visitor waits for the start. The jobs are in Postgres, so unfinished ones run again
- Secret Manager values, given only to the containers that need them
- Managed Postgres and login from Supabase
- GitHub Actions: checks on every pull request, the smoke eval on agent changes, then build and deploy from `main`
- A budget alert created before anything else

## 17. Environments

| | Local | Cloud demo |
|---|---|---|
| Warehouse | DuckDB file | Databricks Free Edition |
| Postgres | Docker | Supabase |
| Redis | Docker | Container in the Cloud Run service |
| Qdrant | Docker | Qdrant Cloud |
| Kafka | Docker | Optional, see `docs/DECISIONS.md` |
| LLM | Mock, or live for evals | Live with a daily limit |

Databricks Free Edition is serverless only, restricts outbound internet access and has no GPU serving. The agent therefore runs outside Databricks and connects in, and fine-tuning runs on another GPU.

## 18. Known limits

- The test set is small, so report counts next to percentages.
- Injected faults are cleaner than real incidents.
- The source-to-mart check only covers totals that can be calculated from raw data.
- One dbt project is used for the main results. Public benchmarks give the outside comparison.
