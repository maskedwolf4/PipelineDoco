<!-- From the planner, 2026-12-29. Nothing is built yet. Read the order in docs/PROGRESS.md first. -->

# Phase 5 plan

Checked on this machine on 2026-12-29 at commit 27c0e55. Items marked *est.* are estimates; other numbers were measured or read from a registry. Phase 4 is built first, so re-read `agent/graph.py`, `pipeline.py`, `adapters/postgres.py` and `docs/plans/phase-4.md` (if it exists) before wave 0.

## 1. The design

**Facts it rests on**

- A clean reset takes 10.8 s, and a broken run takes 6.3 s. dbt uses 265 MB.
- One complete healing with mock replies takes 0.9 s and no dbt build. It ends `escalated` after 3 attempts, because the mock patch has no edits. The first one takes 5 s, for the embedding model. The process then holds 450 MB.
- `get_state_history` returns every step with its time in 25 ms. The last entry's `next` is the step running now.
- `postgres.connect()` runs all table definitions on every call (27 ms). `create index if not exists` takes a `ShareLock`, which blocks writers. Do it once per process.
- The database already holds live healings with their checkpoints, so the recorded run costs no model call.

**Processes**

| Process | Command | Notes |
|---|---|---|
| API | `doco serve` | FastAPI on 127.0.0.1:8000. Never heals. |
| Worker | `doco worker` | Celery, prefork, one child. |
| Web | `npm --prefix web run dev` or `start` | 127.0.0.1:3000, forwards `/api/*` to the API. |

**Postgres is the truth, Redis only a bell.** The new table `jobs` is written before the message is sent, and a message holds only a job ID. A lost, repeated or forged message therefore does no harm.

```sql
create table if not exists jobs (
  id text primary key, user_id text not null,
  kind text not null check (kind in ('break','heal')),
  fault text, seed int, incident_id text references incidents(id),
  mock boolean not null default false,    -- only the smoke test sets it, never a request
  replay boolean not null default false,  -- no budget was left, show the recording
  state text not null check (state in ('queued','running','done','failed')),
  tries int not null default 0, worker_pid int, error text,
  created_at timestamptz not null, finished_at timestamptz);
create index if not exists jobs_user on jobs(user_id, created_at);
```

**Ownership of data.** An incident belongs to the user of the `break` job that points to it. Every API query joins through `jobs.user_id`. Someone else's ID gives 404, the same as an unknown ID.

**Who may use which warehouse file**

| Who | Folder | May run with |
|---|---|---|
| CLI and phase cases 1 to 4 | `.doco/` | the worker (one CLI command at a time) |
| Eval | `.doco/eval/` (has a lock) | the worker, but not when memory is short |
| Worker | `.doco/demo/<break job id>/`, about 30 MB each | everything above |

- The worker sets `DOCO_HOME` for each job. That is safe only with prefork and one task per child, never with threads.
- At start it builds one clean template. Each break copies it, so users never see each other's fault.
- It deletes folders older than a day. If a folder is gone, the job fails with "Break the pipeline again".
- `latest_incident()` must skip incidents that have a job. Otherwise `doco heal latest` could pick up a visitor's incident.

**D30, smallest correct fix.** In `client._call`, hold one Postgres advisory lock from the budget check until the cost is saved. Reuse `heal_lock` by renaming it to `lock(key)`. Order is always incident first, then budget, so there is no deadlock. Model calls then run one at a time, which the limit of 8,000 tokens a minute nearly forces anyway.

## 2. Briefs

### Wave 0: foundations

**0a. Lead**

- **GOAL:** types and packages that both sides build against.
- **FILES:** `core/contracts.py`, `pyproject.toml`, `uv.lock`, `Makefile`, `entrypoints/cli/__init__.py` (register `platform`), `docs/DECISIONS.md`, `docs/PROGRESS.md`.
- **CONTRACT:**

```text
Health        status "ok"|"down", llm_mode, failed: list[str]
Job           id, kind, incident_id|None, state, replay: bool, error|None
IncidentRow   id, failure_kind, failed_node, status, created_at, outcome|None
HealStep      seq: int, node: str, attempt: int, at: datetime   # when the step started
AttemptView   attempt_no, diagnosis|None, patch|None, validation, cost_usd
Recording     recorded_at, git_sha, model
IncidentPage  incident: Incident, attempts, evidence, steps, result: HealResult|None,
              job: Job|None, recording: Recording|None
EvalSummary   split, variant, model, git_sha, cases, metrics, counts, stale_commits
```

- **Packages:** `fastapi celery redis prometheus-client confluent-kafka pyjwt[crypto] uvicorn httpx`. The last three are already installed through others and become direct.
- **Make target:** `app` starts API and worker together and stops both on Ctrl-C.
- **NOT THIS:** no OpenAPI code generator.

**0b. data-engineer** (parallel with 0c)

- **GOAL:** the job store, and a fast clean start.
- **FILES:** `adapters/postgres.py`, `pipeline.py`.
- **CONTRACT:**
  - `connect()` creates the tables once per process and URL, under an advisory lock.
  - `lock(key)` replaces `heal_lock`. `try_lock(key) -> bool` is a context manager that does not wait.
  - `add_break_job(user, fault, seed)` and `add_heal_job(user, incident_id)`. Each runs in one transaction under a lock per user. A second heal returns the existing job, unless that job failed or was a replay.
  - `JobRefused(reason, retry_after)` when the user has an unfinished job, had 6 jobs in the last hour, or 100 jobs are unfinished in total. Constants, not settings.
  - `start_job(id, pid)`, `finish_job(id, ...)`, `unfinished_jobs()`, `job(user, id)`, `user_incidents(user)`, `user_incident(user, id)`.
  - `pipeline.start_from(clean: Path)`: the body that `evaluation._run_case` and `_save_healthy_run` have today.
- **TESTS (live, private schema):**
  - `test_two_users_never_see_each_other`
  - `test_second_heal_returns_the_same_job`
  - `test_seventh_job_in_an_hour_is_refused`
  - `test_parallel_requests_add_one_job`
  - `test_latest_incident_skips_demo_incidents`
  - `test_tables_are_created_once`
  - Run: `uv run pytest -m live tests/test_jobs_live.py`
- **NOT THIS:** no connection pool. The API's thread pool already caps connections at 40.

**0c. ai-engineer** (parallel with 0b)

- **GOAL:** a budget that holds with several processes, and readable steps.
- **FILES:** `adapters/llm/client.py`, `agent/__init__.py`, `evaluation/__init__.py`.
- **CONTRACT:** `agent.progress(incident_id) -> tuple[list[HealStep], list[Evidence]]`, empty when there is no checkpoint. Use `get_state_history`, never SQL on LangGraph's tables. `_call` holds `postgres.lock("llm-budget")`.
- **TESTS:**
  - `test_two_processes_cannot_both_pass_the_budget` (live database, fake provider): money for one call, two processes, exactly one provider call.
  - `test_lock_is_free_after_a_provider_error`
  - `test_progress_shows_the_running_step`
  - The existing client, eval and heal tests.
- **NOT THIS:** no reservation table, no change to the graph.

### Wave 1: P5-1, P5-2, P5-4

Token checks move here from wave 2, because every job needs an owner.

**1. platform-engineer**

- **FILES:** `entrypoints/api/__init__.py`, `entrypoints/api/auth.py`, `entrypoints/worker/__init__.py`, `entrypoints/cli/platform.py`, `docker-compose.yml`, `.env.example`.
- **ROUTES:** all except health need `Authorization: Bearer`.

| Route | Answer |
|---|---|
| `GET /api/health` | 200 `Health`, or 503 naming `postgres` or `redis` |
| `POST /api/demo/break?fault=F01` | 202 `Job`. Allowed: F01, F03, F05, F07. The server picks the seed. |
| `GET /api/jobs/{id}` | `Job` (new route, needed to learn the incident ID) |
| `POST /api/incidents/{id}/heal` | 202 `Job` |
| `GET /api/incidents`, `GET /api/incidents/{id}` | `list[IncidentRow]`, `IncidentPage` |
| `POST /api/dev/token?user=alice` | A token, local issuer only, otherwise 404 |

- **No route reads a body,** so nobody can fill the memory with one. Refusals are 429 with `Retry-After`. A database error is a plain 503 without details.
- **Login:**
  - With `SUPABASE_URL`: `PyJWKClient(<url>/auth/v1/.well-known/jwks.json, timeout=5)`, only `ES256`, issuer `<url>/auth/v1`, audience `authenticated`, and `exp iss aud sub` required. The Supabase page did not state issuer and audience, so confirm both with a real token.
  - Without it: the local issuer, with a key in `.doco/dev-issuer.pem` (mode 0600). It works only if all three hold: `SUPABASE_URL` is empty, the server address of the connection is loopback, and the client address is loopback. Uvicorn trusts forwarding headers from 127.0.0.1 only, so a visitor through a proxy shows the real address.
  - `doco serve` also refuses any other host without `SUPABASE_URL`. `TrustedHostMiddleware` stops DNS rebinding.
- **Worker:**
  - JSON messages only, no result store, `acks_late`, `reject_on_worker_lost`, prefetch 1, soft limit 540 s, hard limit 600 s, visibility timeout 1 hour.
  - Load the embedding and triage models in `worker_process_init`, not in the parent. Their threads do not survive a fork.
  - `run_job(id)`: take `try_lock(id)`, or return. Return if finished. Raise `tries`, and fail after 3, so that a job that kills its child cannot loop forever.
  - `break`: new folder, `start_from`, fault, `run_once`, store the incident ID. `heal`: `agent.heal(id, pr_mode="local")`, then `git.delete_heal_branch`.
  - On `worker_ready`, send every unfinished job again. This covers a killed parent and an empty Redis.
- **Strangers never reach GitHub:** the demo always uses `pr_mode="local"`. The API sends `pr_url` only if it starts with `https://github.com/`, so no local path leaks. It passes text through `mask` and replaces the home folder with `~`.
- **Redis:** `redis:7-alpine`, 127.0.0.1:6379, 64 MB limit, no persistence, `noeviction`.
- **TESTS (test-writer first):**
  - `tests/test_api.py`: `test_every_route_but_health_needs_a_token` (walks the app's routes), `test_forged_tokens_are_refused` (expired, wrong audience, wrong issuer, other key, `alg none`, HS256), `test_local_issuer_is_off_for_an_outside_address`, `test_local_issuer_is_off_with_supabase`, `test_supabase_token_with_a_fake_key_set`, `test_redis_down_gives_503_and_keeps_the_job`.
  - `tests/test_worker_live.py`: `test_killed_child_job_is_finished_once`, `test_killed_worker_job_is_finished_after_restart` (kills the whole process group), `test_job_that_always_kills_its_worker_fails_after_3_tries`, `test_break_then_heal_opens_a_pull_request` (existing recorded replies, real dbt), `test_two_breaks_do_not_share_a_warehouse`.
- **NOT THIS:** no Celery beat, no Flower, no result store, no container for the app in development.

### Wave 2: P5-3, P5-5, P5-6 (two agents in parallel)

**2a. platform-engineer (API only)**

- **FILES:** `entrypoints/api/*`, `entrypoints/worker/__init__.py`, `entrypoints/cli/platform.py`.
- **Live events:** `GET /api/incidents/{id}/events`. An async generator asks `agent.progress` once a second in the thread pool.

```text
id: 4
event: step
data: {"seq":4,"node":"validate","attempt":1,"at":"..."}

event: end
data: {"state":"done","replay":false}
```

  - A reload replays everything from the database, and `Last-Event-ID` skips what was seen. Send a comment every 10 s, `Cache-Control: no-cache, no-transform`, and close after 10 minutes.
  - At most 2 streams per user and 20 in total. More gives 429.
- **Budget:** one gate, in the worker, before a live heal. If today's spend plus `MAX_COST_PER_INCIDENT_USD` exceeds `DAILY_LLM_BUDGET_USD`, set `replay=true`, call nothing and leave the incident open. The check in `client._call` stays as the second line.
- **Recording:** `doco demo-record <incident>` writes `entrypoints/api/recording.json`, an `IncidentPage` with `recording` filled. It refuses anything but a live `pr_opened`. `GET /api/recording` serves it. Good source: incident `284b052c-2856-4370-bfab-a637a7fb3294` (live, first patch refused, second passed, 10 checkpoints). Simpler: `b3e392ca-94a5-498e-808a-08a016a6da54`. Read the file before committing it.
- **`GET /api/metrics/summary`** returns `list[EvalSummary]` from `evals/reports/`, newest per split and variant, without `results`. No reports gives `[]`.
- **TESTS:**
  - `test_events_resume_after_last_event_id`
  - `test_open_streams_do_not_block_other_requests`
  - `test_no_budget_means_replay_and_no_agent_call`
  - `test_recording_is_live_and_has_no_local_paths`
  - `test_summary_hides_case_results`

**2b. platform-engineer (`web/` only)**

- **FILES:** `web/` except `web/tests/`: `package.json`, the lock file, `next.config.ts`, `app/layout.tsx`, `app/page.tsx`, `app/incidents/[id]/page.tsx`, `app/recording/page.tsx`, `app/evals/page.tsx`, `app/globals.css`, `components/IncidentView.tsx`, `lib/api.ts`, `lib/types.ts`.
- **Packages:** `next@16.5.3`, `react` and `react-dom` 19.3.1, `typescript@6.0.3`, `@types/*`, `@playwright/test@1.66.1`, `@axe-core/playwright`. TypeScript 7 works with `next build` only behind an experimental flag. No UI kit, chart, state or data library.
- **Feel:** *It should read like a dispatcher's log for a railway line: one vertical track of timed stops, where the broken stop is unmistakable and the eye always knows what is happening now. Paper and ink colours in light, a night control room in dark, with taxi yellow used only behind dark text and only for what is broken or running. Numbers and evidence are set in a monospaced face with aligned digits, prose in a narrow sans, and there are no cards, gradients or icons for decoration.*
- **Behaviour:**
  - The list has "Break the pipeline" (four plainly named faults) and the user's incidents.
  - The incident page shows, in order: status, live timeline, cause, evidence, diff, validation, and "Repair it" while open. It says "tested locally, no pull request was sent" for local mode, and "mock run" for mock mode.
  - A replay job leads to `/recording`. That page carries a permanent banner: "Recording of a real repair from <date>, not your incident".
  - The eval page always shows counts next to rates, or "No finished evaluation yet".
- **Safety:** no `dangerouslySetInnerHTML`, and no link built from data except a GitHub `pr_url`. Control and direction characters are shown as visible codes, so a diff cannot look different from what it is. Headers: `default-src 'self'`, no framing, no referrer.
- **Access:** `EventSource` cannot send a header, so read the stream with `fetch` and a parser of about 15 lines. Never put a token in an address. Keep it in `sessionStorage`. Status is never shown by colour alone, the timeline is a polite live region, focus is visible, and reduced motion is respected.
- **Next settings:** `compress: false`, or the live stream is held back. Bind to 127.0.0.1. Fonts are local files, not fetched during a build.
- **TESTS (`web/tests/`, test-writer):** `stack.py` creates a private Postgres schema, uses Redis database 1, forces `LLM_MODE=mock`, and starts the real API and worker. Nothing is faked except the model.
  - `break-and-repair.spec.ts`: break, incident appears, repair, steps arrive, reload keeps them, escalated and labelled as a mock run.
  - `recording.spec.ts`: banner, diff and validation are visible.
  - `hostile-text.spec.ts`: a planted `<img onerror>`, a link and a direction character appear as text.
  - `layout.spec.ts`: 390 and 1366 px, light and dark, no sideways scroll, no serious axe finding, keyboard only.
  - `tests/test_web_types.py`: field names in `types.ts` match the contracts.
- **Browser:** `channel: 'chrome'`, which uses the installed Chrome 159. No browser download.
- The lead looks at every page at both widths before accepting.

### Wave 3: P5-7, P5-8 (two agents in parallel)

**3a. platform-engineer (`infra/`, `.github/` and `web/Dockerfile`)**

- **FILES:** `infra/{main,network,services,secrets,alarms,variables,outputs}.tf`, `infra/tests/plan.tftest.hcl`, `infra/.terraform.lock.hcl` (commit it), `infra/api.Dockerfile`, `web/Dockerfile`, `.github/workflows/{checks,deploy}.yml`.
- **CONTRACT:**
  - `aws_budgets_budget` with an email alert is applied first, by target.
  - Two public subnets and no NAT gateway. Tasks accept traffic only from the load balancer.
  - Three Fargate services. `/api/*` goes to the API, everything else to the web app. HTTPS with a certificate, port 80 redirects.
  - Redis is a second container in the worker task. If it restarts empty, the worker's start sends the jobs again.
  - Secrets Manager entries are created **without a value**, so none reaches the state or the code. Each task role reads only its own.
  - The Python image needs the repository with `.git`, because the agent reads models and tests patches through git.
  - `checks.yml` runs on `pull_request`, never `pull_request_target`: `make check`, the web build and Terraform. The smoke eval runs only when agent files change and the branch is in this repository.
  - `deploy.yml` uses OIDC, not stored AWS keys. It does nothing unless the repository variable `DEPLOY_ENABLED` is `true` and the `production` environment is approved. Pin actions by commit.
- **TESTS:** P5-7. Also `terraform -chdir=infra test` with `mock_provider "aws"`, which plans without an account. It asserts that only the load balancer is open to the internet, that no secret has a value, and that the budget exists. Run `actionlint` once.
- **NOT THIS:** no apply, no NAT, no autoscaling, no second environment.

**3b. data-engineer (Kafka)**

- **FILES:** `adapters/kafka/__init__.py`, `entrypoints/cli/data.py` (`--source`), `faults/__init__.py` only if needed. The lead adds the broker to `docker-compose.yml` from this brief: `apache/kafka-native:4.4.0`, profile `kafka`, 127.0.0.1:9092, 384 MB limit.
- **CONTRACT:** `through_stream(landing: Path) -> int`. It publishes the broken landing files as one JSON message per trip to a new topic. The first message of each day carries the column names and types. It then reads them back, rebuilds the daily files from the messages alone, and deletes the topic. Column names are quoted, and types are checked against a fixed list. A missing broker gives one line on stderr and exit 1.
- **TESTS:** `test_clean_data_through_the_stream_gives_the_same_marts` (live), `test_unknown_type_in_a_message_is_refused`, then P5-8.
- **NOT THIS:** no always-running consumer and no schema registry. Call it "a replayed stream", not real time.

### Wave 4: metrics and README

**4a. platform-engineer**

- **FILES:** `entrypoints/api/metrics.py`, `entrypoints/api/__init__.py`, `docker-compose.yml` (profile `monitoring`), `infra/monitoring/{prometheus.yml,datasource.yml,dashboards.yml,dashboard.json}`.
- **CONTRACT:** `/metrics` lies outside `/api`, so the load balancer never routes to it, and it answers loopback only. Names: `doco_jobs{state}`, `doco_heals_total{outcome,llm_mode}`, `doco_llm_cost_usd_today`, `doco_seconds_to_pull_request`, and a request latency histogram by route pattern. All but latency come from Postgres when scraped, so the worker needs no port.
- Both containers use the host network and listen on 127.0.0.1 only: Prometheus 9090 (128 MB), Grafana 3001 (256 MB, view-only without login).
- **TESTS:** `test_metrics_match_the_database`, `test_metrics_are_refused_from_outside`, `test_dashboard_uses_only_metrics_that_exist`.

**4b. Lead: README.** See section 7.

## 3. What each case does

Before a phase check: `make up`, then `make app` in live mode, and `BASE_URL=http://127.0.0.1:8000`. The smoke commands also need `POSTGRES_URL`.

| Case | Exactly what happens | How it can fail honestly | Time |
|---|---|---|---|
| P5-1 | One request to health | Postgres or Redis is down | 1 s |
| P5-2 | New user, break F01, wait for the incident, heal (`accepted_status`), wait, print `outcome` and `llm_mode` | In mock mode it always ends `escalated`, so it cannot pass without a model | 45 s *est.* |
| P5-3 | Every protected route without a token must give 401. Four forged tokens must be refused. User A must see a planted incident (200). User B must get 404 on page, events, heal and job, and must not see it in the list. | A's 200 is required, so an API that blocks everyone fails | 3 s |
| P5-4 | See below | Any unfinished incident counts as `lost`, exit 1 | 60 to 75 s *est.* |
| P5-5 | See below | In mock mode it exits 1 with "Nothing was proven" | 5 s *est.* |
| P5-6 | `next build`, then the four specs on the real stack with mock replies | | 90 s *est.* |
| P5-7 | fmt, init, validate | | 15 s *est.*, but about 6 minutes the first time |
| P5-8 | Reset, inject, through the broker, run | No broker, or columns that differ | 35 s *est.* |

**P5-4 in detail**

- The smoke command plants 50 small incidents in the database, one for each of 50 new users, with `mock=true` on their jobs. No request can set that flag.
- It sends 50 real heal requests over HTTP. The real worker runs the real agent on each, at 0.9 s, without dbt or a paid call.
- After 10 are done, it kills the worker's child with SIGKILL while a job runs. It does this only on a local address, and only after checking that the process is a doco worker.
- `lost` is 50 minus the incidents with exactly one stored result. It also prints `killed_worker` and `run_again`, and fails if the kill did not hit a running job.
- It deletes its own rows at the end. Say openly that this proves the queue, not 50 repairs.

**P5-5 in detail**

- It plants a spend row equal to the daily limit, and removes it in `finally`. If the command itself is killed, the demo stays in replay until midnight UTC, which is the safe side.
- It heals a planted incident over HTTP and expects `replay: true`.
- It calls `client.complete` directly and expects `BudgetExceeded`, so the second line is tested too.
- `live_calls_after_limit` counts stored model calls for these incidents. `replay_labeled` needs the job flag and a filled `recording` in `/api/recording`. The browser test checks the visible banner.

## 4. Security: this project now listens on a port

| Someone could try | What stops it |
|---|---|
| Reach the API, Redis, Postgres or Grafana from the network | Everything binds to 127.0.0.1 |
| Use the local login on a public address | The three conditions in brief 1 |
| Forge a token or swap the algorithm | Fixed ES256, all claims required |
| Read or heal another user's incident | Owner join in every query, 404 |
| Flood with random key IDs | PyJWT waits 30 s between key refreshes |
| Spend the owner's money | 6 jobs an hour, one at a time, daily budget, budget lock |
| Make many accounts | Global budget, 100 unfinished jobs at most |
| Hold many streams open | Limits per user and in total, no thread per stream |
| Send huge bodies or SQL | No route reads a body; fault from a fixed list; parameters only |
| Run script through a log, column name or model text | Shown as text only, content policy, visible control characters |
| Call the API from another website | No cookies, no CORS headers, host check |
| Push a harmful queue message | JSON with a job ID only, looked up in Postgres |
| Publish to GitHub from the demo | Always local mode |

## 5. Downloads and memory

| New | Download | At 0.5 MB/s | Memory |
|---|---|---|---|
| Python packages | about 7 MB | 15 s | API 200 MB *est.*, worker 650 MB *est.*, plus 265 MB while dbt runs |
| Redis `7-alpine` | 0, already here | | 64 MB limit |
| npm packages | 118 MB | 4 min | `next start` 150 MB, build 1 GB *est.* |
| Browser | 0, installed Chrome | | 400 MB *est.* |
| Terraform AWS provider 6.75 | 178 MB | 6 min | up to 1 GB *est.* |
| Kafka native 4.4.0 | 58 MB | 2 min | 384 MB limit |
| Prometheus v3.17.0 | 119 MB | 4 min | 128 MB limit |
| Grafana 13.0.16 (newer ones are over 500 MB) | 362 MB | 12 min | 256 MB limit |

Fetch the Terraform provider before P5-7: the case stops after 600 s. Start the Grafana download during wave 3.

**Never at the same time**, with about 2 GB available:

- `next build` or `terraform validate` with a running worker
- P5-6 with `make app` or `next dev`
- Kafka or Grafana with the browser tests
- `make check` with any of these

P5-6 and P5-7 follow the smoke cases in the same `phase-check`, so `make app` is still running then. Measure this early. If memory runs short, start the worker with a lighter parent rather than changing the case.

## 6. Time and live model

Basis: agents write about 1,000 tokens in 7 s, so commands, downloads and looking at pages take most of the time. All *est.*

| Wave | Time |
|---|---|
| 0 | 20 min |
| 1 | 35 min |
| 2 | 45 min |
| 3 | 30 min |
| 4 | 25 min |
| Final checks and verifier | 25 min |
| **Total** | **about 3 hours**, without repeated failures |

**Live model**

| Case | Requests |
|---|---|
| P5-2 | at least 2, at most 6 (up to 3 more if phase 4 asks a model for triage). About 6,000 tokens at the least. |
| P5-5 | 0, but the server must be in live mode |
| All others, and the recording | 0 |

- Any change under `core/`, `adapters/`, `agent/` or `pipeline.py` makes an eval report outdated, and phase 5 changes all four. Finish and freeze all code of phases 4 and 5, **then** run the one selected evaluation, then P5-2.
- Each repeat of the full phase check costs at least 2 more requests. Use `CASE=` while fixing.
- Groq's daily token limit is reached long before a budget of $1. For the demo, set `DAILY_LLM_BUDGET_USD` near 0.05 and `MAX_COST_PER_INCIDENT_USD` near 0.02. Otherwise visitors get provider errors instead of the recording. For the evaluation, set them back.

## 7. README: what it may claim

- **Now:** no rates at all. `evals/reports/` does not exist, and 22 of 37 cases are not a report. It may describe the design, the guardrails and the limits, and say "The evaluation is not finished".
- **After a full dev run:** its numbers with counts, commit and date, labelled as dev, with the caveats at the end of `docs/plans/phase-3.md`.
- **The holdout result** only after the owner has run it. The phase asks for this one, so the README stays incomplete until then.
- No public benchmark claim before P5-10. Say that the cloud part was validated, never deployed.

## 8. For the owner

- **P5-9:** on the local address, someone sits at this laptop, opens `http://127.0.0.1:3000` and gets no help. Note where they hesitate.
- **P5-10:** run one public benchmark, and record command, date and score.
- **Deployment checklist:**
  1. Domain and certificate. Without HTTPS, login tokens travel in the open.
  2. Supabase project with ES256 signing keys.
  3. Web login button (question 1).
  4. `terraform init`, then apply the budget alone: `-target=aws_budgets_budget.monthly`.
  5. Read `terraform plan`, then apply.
  6. Set secret values from a file, not on the command line: `POSTGRES_URL`, `GROQ_API_KEY`, `QDRANT_API_KEY`, and the Langfuse keys if used.
  7. Build and push images, then `doco kb load` against the hosted Qdrant.
  8. Set `BASE_URL`, and run P5-1 and P5-2.
  9. `terraform destroy` after the demo.
- **Cost drivers a month** (us-east-1, running all the time; Fargate prices checked, the rest from memory, so check them):

| Item | About |
|---|---|
| Worker, 1 CPU and 3 GB | $40 |
| Public IPv4 addresses, about 5 | $18 |
| Load balancer | $17 plus traffic |
| API and web, 0.25 CPU and 0.5 GB each | $18 |
| Secrets, logs and images | $5 |
| **Total** | **about $100**, without the model |

## 9. Risks

- Phase 4 may change the graph, the triage call and the worker's memory. Measure the worker again first.
- P5-3, P5-4 and P5-5 use the local issuer and the database, so they do not run unchanged on a deployed address. Only P5-1 needs no change, and P5-2 needs a real user token.
- The Docker images are written but not built here. A Python image would take a long download, so the first real build may fail.
- Databricks is not built, so a cloud demo would run DuckDB inside the worker, and broken copies vanish when it restarts.
- One worker child means visitors wait in line: about 8 s for a break and 20 to 40 s for a repair.
- Live runs vary. P5-2 can fail because the model failed, not the queue. Report it as such.

## 10. Open questions, with my default

1. **Supabase login button in the web app?** Default: leave it out until a project exists. The API side is built and tested with a fake key set. The button needs about 30 lines and one package, and could not be tested now.
2. **Celery and Redis, or a queue in Postgres alone?** Default: keep them, as `ARCHITECTURE.md` says. Postgres alone would be smaller, because `jobs` already holds the truth.
3. **Qdrant in the cloud?** Default: a hosted free cluster. A container on Fargate loses its data on restart.
4. **`GET /api/jobs/{id}`, `GET /api/recording` and `POST /api/dev/token` are not in `ARCHITECTURE.md` section 15.** Default: build them, and ask the owner to add them.
5. **Repair automatically after a break?** Default: no, a second click. That click is the one that costs money.

**Skipped:** connection pool, autoscaling, Celery beat, alert rules, generated TypeScript types. **Not checked:** Next.js streaming through its forwarding, memory of the web build and of Terraform, and Celery's behaviour after a kill. The first tests of waves 1 and 2 cover the first and the last. My probe used a private database schema and a scratch folder, and both are deleted.

## Settled by the lead

- The default answers to all five open questions stand until the owner says otherwise.
- `make app` runs in live mode only for the final live cases. While building, everything runs with `LLM_MODE=mock`.
- The kill in P5-4 may only hit a process that the smoke command has just checked to be a doco worker of this project.
- From the phase 4 plan: the triage champion lives in `mlruns/`, which git ignores. The API image must contain it, and the worker loads it at its start.
- One live healing is planned for P5-2, because the whole day shares 200,000 tokens. Section 4 of `docs/plans/phase-4.md` has the budget.
