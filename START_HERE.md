# PipelineDoco: start here

This folder holds the plan, rules, checks and agent team for PipelineDoco. It has no application code yet. Claude Code builds that, one phase at a time.

## Set up

1. Install Claude Code, Docker, `uv`, `make` and Python 3.11 or newer. On Windows, use WSL. If you already have Claude Code, run `claude update`.
2. Open a terminal in this folder:

   ```bash
   cp .env.example .env
   git init -b main
   git add -A
   git commit -m "chore: PipelineDoco plan, rules and agent team"
   git switch -c phase-1
   ```

3. Read `ARCHITECTURE.md`, then change anything you disagree with. Mark the choices you agree with as `Accepted` in `docs/DECISIONS.md`.
4. Read `evals/golden/fault_catalog.toml` and check every label.
5. Commit your changes, then start `claude` in this folder.

## The team

| Agent | Does |
|---|---|
| Lead | The session you talk to. Assigns work, checks it and commits |
| `planner` | Writes the brief for each case |
| `test-writer` | Writes failing tests before the code |
| `data-engineer` | dbt, faults, detection, sandbox, drift |
| `ai-engineer` | MCP, LangGraph, RAG, evals, triage model |
| `platform-engineer` | API, worker, dashboard, Terraform, CI |
| `verifier` | Tries to prove that the phase is not finished |

You do not start the agents yourself. The lead does that. To ask one directly, mention it by name: `Use the planner agent to explain P2-4`.

## Build a phase

| Way | Type this | Use it when |
|---|---|---|
| Step by step | `/phase 1` | You want to approve each plan and learn from each case |
| Looping | The Phase 1 block from `PROMPTS.md` | The scope is clear and you will review at the end |

Use `/phase` for the first few cases. Switch to the loop when you trust the results.

`/goal` does not change permissions, so Claude still asks before commands that `.claude/settings.json` does not allow. It also asks before each full eval, because those cost money.

## Token use

Each agent reads its own context, so a team uses clearly more tokens than one agent. To lower it:

- Use `/phase` instead of the loop.
- Add a `model:` line, such as `model: sonnet`, to the top block of `test-writer.md` or an engineer file. Keep the strongest model for the lead and `verifier`.
- Start a new session for each phase.
- Run `/goal` with nothing after it to see the tokens spent so far.

## After each phase

1. Run `make check` and `make phase-check PHASE=1` yourself.
2. Read the diff. You should be able to explain every file.
3. Do the manual cases, then sign off in `docs/PROGRESS.md`.
4. Merge into `main` and create the next branch, for example `git switch -c phase-2`.
5. Start a new Claude Code session for the next phase.

## What each file does

| File | Purpose |
|---|---|
| `CLAUDE.md` | How the lead runs the team. Loads `AGENTS.md` too |
| `AGENTS.md` | Rules, commands and folder ownership for every agent |
| `ARCHITECTURE.md` | System design, data model, tools and guardrails |
| `PROMPTS.md` | Five multi-agent loop prompts to paste |
| `docs/phases/phase-1.md` to `phase-5.md` | Scope, your tasks and build order |
| `docs/phases/cases.toml` | The acceptance cases that decide if a phase is done |
| `docs/EVALS.md` | Test set, metrics and honest-reporting rules |
| `docs/PROGRESS.md` | Where the work stands |
| `docs/DECISIONS.md` | Choices and reasons |
| `evals/golden/fault_catalog.toml` | The 12 faults and the correct action for each |
| `scripts/phase_check.py`, `Makefile` | Run the checks |
| `.claude/agents/` | The six specialist agents |
| `.claude/skills/phase/` | The `/phase` command |
| `.claude/settings.json` | What Claude may do, must ask about, or may not do |

The `.claude` folder and the `.env.example` file are hidden by default in most file managers.

## Limits of the protections

The settings stop Claude Code from editing the checks or reading the holdout cases with its normal file tools and common commands. They are not a sandbox: a script could still open those files. Folder ownership is a rule that the lead checks, not a technical lock. Keep the holdout cases outside this folder until you run them if you want to be certain.
