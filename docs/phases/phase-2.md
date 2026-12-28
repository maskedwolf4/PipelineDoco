# Phase 2: An agent that fixes one failure

**Result:** a renamed column leads to a correct pull request without your help.

**Read first:** `ARCHITECTURE.md` sections 3, 8, 9 and 13.

## Owner tasks

- [ ] Add the LLM keys and model names to `.env`, and set a spending limit with each provider
- [ ] Create a GitHub token that can access only this repository, with permission for contents and pull requests
- [ ] Protect the `main` branch so that it needs your review
- [ ] Review the first real pull request yourself (P2-7)

## Build order

1. LLM client with mock mode, fallback, cost limits and Langfuse tracing
2. MCP server with the seven tools for this phase (all except `search_knowledge`) and `doco mcp-check` (P2-1)
3. SQL check that accepts one `SELECT` statement only, plus a read-only database connection (P2-5)
4. LangGraph graph with a Postgres checkpointer: gather, diagnose, propose
5. Patch policy: allowed paths, line limit, no weakened tests
6. Sandbox: apply the patch in a git worktree against a copy of the DuckDB file, then run `dbt build` and compare totals
7. PR opener with two modes: `local` writes the branch and description to disk, `github` opens the real one (P2-2, P2-3)
8. Attempt limit and escalation (P2-4)
9. Prompt-injection case: put an instruction in an error message and prove it changes nothing (P2-6)

## Design notes

- Triage in this phase is a simple rule. The model comes in Phase 4.
- The agent returns structured output: cause, evidence used, confidence and a unified diff.
- On a failed attempt, give the agent the validator's exact error, not a summary.
- The phase cases use the default, `--pr-mode local`. Use `github` only for P2-7.
- The pull request says what broke, the evidence, the change, the test results and the cost.

## Not in this phase

RAG, the full eval, other fault types, and the API.
