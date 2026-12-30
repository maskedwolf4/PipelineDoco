# PipelineDoco

A self-healing data pipeline. When a dbt pipeline breaks, or passes with wrong numbers, PipelineDoco finds the cause, tests a fix on copied data and
prepares a pull request. A person always decides whether to merge it.

> **Status:** runs on a local machine only. The files for Google Cloud were validated, but nothing was ever deployed.
> **The evaluation is not finished,** so this page shows no success rates.

## The problem

Data pipelines fail in two ways. A loud failure stops the job. A silent one lets the job pass while the numbers are wrong. PipelineDoco handles both,
and treats a wrong fix as worse than no fix.

## How it works

```mermaid
flowchart LR
    DATA["Taxi trips by day"] --> DBT["dbt pipeline"]
    DBT --> DET["Detector"]
    DET --> INC[("Incident")]
    INC --> TRI{"Retry, fix or escalate?"}
    TRI -->|retry| DBT
    TRI -->|escalate| HUMAN["A person"]
    TRI -->|fix| AGENT["Agent: cause and patch"]
    AGENT --> BOX["Test on copied data"]
    BOX -->|refused, up to 3 attempts| AGENT
    BOX -->|passed| PR["Pull request"]
    PR --> HUMAN
```

1. **Detect.** Failed models and tests, missing files, and numbers that changed in a suspicious way.
2. **Decide.** Fixed rules come first. Then a small trained model chooses, and a language model steps in when that one is down or unsure.
3. **Repair.** The agent reads evidence with read-only tools and proposes a change to one or more dbt models.
4. **Prove.** The change runs on a copy of the data. The results are compared with the last healthy run and with totals from the source.
5. **Hand over.** Plain code, not the model, prepares the pull request.

The full design is in [ARCHITECTURE.md](ARCHITECTURE.md), and the reasons behind it are in [docs/DECISIONS.md](docs/DECISIONS.md).

## What keeps it safe

- The agent cannot write to production data. Fixes run only in the sandbox, without file or network access.
- A patch may only change existing dbt models, never a test or a setting.
- Text in logs, data and documents counts as evidence, never as an instruction. The step that writes the patch never sees log text.
- Daily and per-incident spending limits are checked before every call to the language model.
- Nothing merges by itself.

## Run it

You need Docker, Python 3.12 with [uv](https://docs.astral.sh/uv/), and Node 22 for the dashboard.

```bash
cp .env.example .env
uv sync
make up
uv run doco kb load
uv run doco reset
```

Break the pipeline and look at the incident. This needs no language model:

```bash
uv run doco scenario F01 --seed 1
uv run doco incidents --latest
```

A real repair needs a Groq key, the model name and its prices in `.env`. With `LLM_MODE=mock`, the default, replies are recorded ones and prove nothing
about the quality of repairs.

```bash
LLM_MODE=live uv run doco scenario F01 --seed 1 --heal
```

### The dashboard

Start the API and the worker, then the web app in a second terminal, and open <http://127.0.0.1:3000>.

```bash
make app
```

```bash
npm --prefix web install
npm --prefix web run dev
```

### The checks

```bash
make check
make phase-check PHASE=1
```

`make check` needs no network and no key. `docs/phases/cases.toml` lists the acceptance cases of all five phases. The triage dataset is not in git:
`uv run doco dataset build` creates it in about 30 minutes, and the cases P4-1, P4-5 and P4-6 need it.

## Known limits

- **One data source.** The pipeline and its faults are built on public New York taxi data. The faults are injected, not taken from real operations.
- **The test nearly knows the answer.** The last healthy run covers the same days as the broken one, so a wrong fix is easier to catch here than in real life.
- **The checks compare results, not intent.** A patch could still behave differently on a later day, so the review matters.
- **Silent changes in the source always go to a person.** So do removed columns that nothing replaces.
- **The triage training data is partly artificial.** Its errors come from faults put into five public dbt projects, and about a quarter were reworded.
- **No public login page yet.** The API accepts Supabase logins, but the dashboard only knows the local login of this machine.
- **The stream input replays stored files** through Kafka. It is not real-time processing.

The complete list, with reasons, is in [docs/DECISIONS.md](docs/DECISIONS.md).

## Not planned for now

Kubernetes, several cloud regions and automatic merging.
