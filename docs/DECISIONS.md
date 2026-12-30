# PipelineDoco decisions

One entry per choice that someone could reasonably question. Interviewers ask about these, so write the reason in your own words.

**Status:** `Proposed` means a starting point that the owner has not confirmed. `Accepted` means confirmed. `Replaced by D<n>` keeps the history.

| ID | Choice | Reason | Alternative | Status |
|---|---|---|---|---|
| D1 | Python 3.12 with FastAPI | Fits the data and ML libraries. Already used in Cortex and FinSight | Go or Node backend | Proposed |
| D2 | DuckDB first, Databricks second | Free and fast for hundreds of test runs. Databricks shows the same models on a real platform | Databricks only | Proposed |
| D3 | NYC taxi data | Has money, time and a dimension table, which the silent faults need | Jaffle Shop (too small) | Proposed |
| D4 | LangGraph for the agent | Checkpoints and explicit steps. Already used in Cortex | A plain loop | Proposed |
| D5 | Read-only MCP tools, plain code opens the pull request | The model has no write access to misuse | Give the agent GitHub tools | Proposed |
| D6 | Qdrant with hybrid search | Error codes and column names need exact matching. Already used in Cortex | Postgres with pgvector | Proposed |
| D7 | Groq first, Bedrock as fallback | Same setup as FinSight. One client hides the difference | One provider | Proposed |
| D8 | Langfuse for tracing | Already chosen for the finance project | Opik, as in Cortex | Proposed |
| D9 | Celery with Redis | Well-known job queue. Healing is too slow for a request | AWS SQS with a custom worker | Proposed |
| D10 | Supabase for login and cloud Postgres | Less to build and run. Already used before | Cognito and RDS | Proposed |
| D11 | AWS ECS Fargate | Enough for three services. Already used for Cortex | EKS | Proposed |
| D12 | Fine-tune a small classifier first | Runs on a CPU, and the task has only three labels | LoRA on a small language model | Proposed |
| D13 | Kafka runs locally, optional in the cloud | A managed cluster costs money while idle, and the demo works without it | Managed Kafka | Proposed |
| D14 | Build with a lead agent and specialists that own separate folders | Parallel work without conflicts, and nobody approves their own work | One agent for everything, which uses fewer tokens | Proposed |
| D15 | Specialists share one checkout instead of using git worktrees | Worktrees start from the default branch by default, so they would miss unmerged phase work | One worktree per agent | Proposed |
| D16 | Faults change the delivered landing files, never the warehouse or the clean copy | A real source breaks the same way, and reset only has to copy the clean files back | Change the raw tables with SQL | Proposed |
| D17 | Schema faults change all 31 daily files, row faults change one day | The fix can then reproduce the clean marts exactly, which is how a fix is scored | Change only the newest day | Proposed |
| D18 | No uniqueness test on the zone table, although a real project would have one | The fault catalog defines F06 as silent, and this test would make it loud | Add the test and relabel F06 | Proposed |
| D19 | `doco reset` keeps the run history and records one healthy run | Every scenario then has a clean baseline for the schema diff | Clear the history | Proposed |
| D20 | The model returns the full new text of a model file, and plain code builds the diff | Model-written diffs often have wrong line counts, which would waste one of three attempts. `phase-2.md` asks for a unified diff, and the stored patch still is one | The model writes the diff | Proposed |
| D21 | A patch may only change existing `.sql` files under `pipeline/models/` | Stricter than `ARCHITECTURE.md` section 9. Tests live in `schema.yml`, so no patch can touch one | Allow all of `pipeline/models/**` and compare the tests | Proposed |
| D22 | The agent does not write its own SQL in Phase 2 | F01 does not need it. The tool exists and is attacked in tests, and is first used in Phase 3 | Let the model query from the start | Proposed |
| D23 | dbt and the agent's queries run with DuckDB file and network access locked off | SQL could otherwise read `.env` or download extensions. Production gets the same lock, because a merged patch runs there | A list of forbidden function names | Proposed |
| D24 | Token prices come from the environment, and live calls refuse to run without them | The model name comes from there too. A guessed or missing price would break the budget limit | A price table in the code | Proposed |
| D25 | `openai/gpt-oss-120b` on Groq, without a fallback model for now | The owner asked the lead to choose. It is the strongest production model on the account that guarantees a fixed JSON format, and no shutdown is announced (checked 2026-12-28) | `gpt-oss-20b` at half the price but weaker, or `qwen3.8-27b`, a preview model with output at 5 times the price | Proposed |
| D26 | A patched model may read tables only through `ref()` or `source()` | The sandbox copy still holds the last healthy tables. A model that read its own old table would match every number and never see new data again | Empty the copy before each build | Proposed |
| D27 | Known limit: a patch that hard-codes the known results, or that behaves differently on a later day (`now()`, a fixed date, `random()`), can still pass | The checks compare results, not intent. The person who reviews the pull request is the safeguard until Phase 3 compares totals with the source | Require the same `ref()` calls as before, which is easy to get around | Proposed |
| D28 | A healing that stopped because of the budget, a rejected key or an unreachable provider is final for that incident | One incident has one stored result, so a repeated request never pays twice. A new pipeline run raises a new incident that can be healed. Such a stop can come before any diagnosis, although `ARCHITECTURE.md` section 3 promises one | Let a stopped healing start again | Proposed |
| D29 | Known limit: changed column types, and values that only the intermediate model holds, are not compared | Since 2026-12-29 the sandbox also compares every staging column and the number of columns of each model, after the eval rehearsal found that a patch could ruin a column that no mart uses. A patch can still turn a number into text. Changes to `fct_zone_demand` below one cent are rounded away. The reviewer sees the diff | Compare every table in full | Proposed |
| D30 | Known limit: two processes can both pass the budget check and overspend by one call each, less than one cent | One local user runs one healing at a time. Phase 5 adds several workers and needs a lock there | Lock around every model call now | Proposed |
| D31 | The step that writes the patch never sees log text, and a patch may not add comments | In the first live run the model obeyed an order hidden in a log and added a comment. Without the log it ignored the same order in 4 of 4 runs, and an order to change numbers in 2 of 2 (dev runs, 2026-12-28) | A stronger warning in the prompt, which depends on the model | Proposed |
| D32 | Known limit: an order can still reach the patch through the diagnosis or through a source column name | An order aimed at the diagnosis got into the cause in 3 of 3 live runs. An order written as a column name reached the patch step directly, and the model added the column it asked for in 1 of 1 live run. Plain code keeps it away from tests, settings, production, measured numbers and comments. Since 2026-12-29 the patch step sees only plain column names, and a new column is refused, which closes the second way as it was found. What is left is a change that no check compares (D29), or text inside a string, so the reviewer has to read the diff | In Phase 3: limit the diagnosis to fixed fields, and show the patch step only column names that look like plain identifiers | Proposed |
| D33 | DuckDB and sqlglot must agree on the comments and the number of statements in any SQL that did not come from us | They read `//*` differently, so a patch with a hidden `drop table` looked like harmless text to our checks. DuckDB is what runs the SQL, so it has the last word | Trust one parser | Proposed |
| D34 | Phase 3 runs one full evaluation, with RAG | The owner wanted to save requests and cost. It stopped at 22 of 37 cases, at Groq's daily limit | Two full runs | Replaced by D43 |
| D35 | A silent change in the source always escalates, by plain code | A patch that divides by 100 or shifts the time by 5 hours passes every check, and only the source's owner knows whether that is right | Let the model decide | Proposed |
| D36 | Known limit: the last healthy run covers the same days as the broken one, so the sandbox nearly knows the right answer | A low wrong-fix rate is partly built in. Say so next to every published number | Hold back the newest day from the healthy run | Proposed |
| D37 | `BAAI/bge-small-en-v1.5` for embeddings, on the CPU | Small enough for this machine (67 MB), MIT licence, no request quota | A hosted embedding model | Proposed |
| D38 | Known limit: an incident holds up to 5 rows of a failed test, and a pull request shows them | The agent needs the values to find the cause. The taxi data is public. For private data, a real pull request would publish those rows on GitHub | Show only the shape of a value, such as `A999` | Proposed |
| D39 | Known limit: whoever wrote the agent's prompts knew the kinds of faults in the catalog | The prompts hold no fault names, columns, values or examples, only general rules. Real failures of other kinds can still go worse than the dev numbers | Have the prompts written by someone who has not seen the catalog | Proposed |
| D40 | The agent keeps hybrid search, although dense search found one more document (39 against 38 of 50) | One question is noise, and the questions are drafts that the owner has not reviewed. Exact error codes still need keywords. Changing it now would be tuning on the test | Dense search only | Proposed |
| D41 | A failed model always escalates when the source removed a column and added none, by plain code | Nothing in the source can replace what is gone. In live trials the model filled in null or 0 although its instructions forbid it. It may escalate a case too many, which is the safe side | Leave it to the model and the sandbox | Proposed |
| D42 | Known limit: before the first healthy run, a made-up value can pass | There is no schema and there are no numbers to compare with, so only the build, the tests, the patch policy and the source totals are left. The pull request then says that no numbers were compared. `doco reset` records a healthy run, so this affects a new installation only | Escalate everything until there is a healthy run | Proposed |
| D43 | All code of phases 3, 4 and 5 is finished first. Then one selected evaluation runs on the combined code, with and without RAG | The owner decided this on 2026-12-29, because the long runs wait for Groq's daily limit. P3-7 asks for 37 cases and P3-8 for the dev split, so both stay open and phase 3 cannot be final | Finish the full runs first | Accepted |
| D44 | The selected cases are F01-2, F02-3, F03-3, F04-2, F05-1, F06-2, F07-2, F08-2, F09-2, F10-1, F11-1, F12-1 and B01-1 | One for each fault type: the lowest dev seed that no live trial used. Fixed before any result on the combined code. Six of them ran in the unfinished full run, and F02-3 failed there | Choose cases that went well, which would flatter the number | Proposed |
| D45 | The triage model may read which kind of dbt test failed | Without it, all failed tests look the same. `ARCHITECTURE.md` section 12 names only the kind, the error and the schema diff | Leave it out | Proposed |
| D46 | MLflow keeps its registry in a local SQLite file, without a server | One user on one machine. A server would cost memory that this machine does not have | An MLflow server in Docker | Proposed |
| D47 | From 2026-12-30 on, the engineer writes the failing tests in the same step as the code | The owner wants phases 4 and 5 in about two hours. The verifier still judges work that it did not do | A test-writer before every step, as `AGENTS.md` describes | Proposed |
| D48 | Known limit: `unseen_fault_types` is the test split to trust. `seen` and `unseen_project` mostly measure robustness to noise | Before noise is added, all 40 `seen` and 31 of 39 `unseen_project` examples are near-duplicates of a training error, and there are only 149 distinct texts. `leakage: []` holds only after the noise. 244 of 1,054 examples are rewritten in the style of other engines, from memory and not from real logs. Say this next to every triage score | Drop the near-duplicates, which would leave too few test examples | Proposed |
| D49 | Prometheus and Grafana publish their ports on 127.0.0.1 instead of using the host network | Docker Desktop runs in a virtual machine, where the host network reaches nothing on this computer. `/metrics` therefore also accepts the name `host.docker.internal`, still only over connections from this machine | The host network, which needs a plain Docker engine | Proposed |
| D50 | Known limit: the cloud image holds no triage champion, so a deployed worker would ask the language model instead | The registry is a local file that stays out of every image. Nothing is deployed, and a hosted registry in `MLFLOW_TRACKING_URI` would solve it | Copy `mlruns/` into the image, with everything else in it | Proposed |
| D51 | In the cloud, the API may also reach Redis in the worker's task | Jobs are queued there. Everything else accepts traffic only from the load balancer | A separate managed Redis, which costs more | Proposed |

## Details

Add a short section here when a table row is not enough:

```text
### D<n>: <choice>
Problem:
Options:
Why this one:
What would change my mind:
```
