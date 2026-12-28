# Owner to-do list

Only you can do these. The lead adds to this list as work goes on. Results so far are **dev set only**.

## Needed before live cases can run

1. **LLM access: done for phase 2.** The key works, and the lead set the model and its prices in `.env` (D25).
   - Set a spending limit in Groq's console, as a second line of defence behind the budget in `.env`.
   - **Before phase 3:** the account allows 100 requests a day and 8,000 tokens a minute. One dev eval has 37 cases and needs at least
     two requests for most of them, and phase 3 runs it with and without RAG. That does not fit in a day, so upgrade to Groq's
     Developer plan first.
   - Optional fallback: `LLM_FALLBACK_MODEL`, its two prices and `AWS_REGION`, with AWS credentials that may call Bedrock.
2. **The `.claude/` folder.** `START_HERE.md` lists `.claude/agents/`, `.claude/skills/phase/` and `.claude/settings.json`,
   but the folder is not in this checkout. File managers hide it, so it was probably missed when copying. Without it there are
   no permission rules protecting the owner-only files, and the lead uses general-purpose agents with the role written in the brief.

## Optional

- **Databricks (P1-7, not blocking).** Set `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `DATABRICKS_HTTP_PATH` in `.env`.

## Manual cases

- **P1-8.** Explain each dbt model and each fault out loud without notes. The models are in `pipeline/models/`, the faults in
  `src/pipelinedoco/faults/__init__.py`. To see one break: `uv run doco scenario F01 --seed 1`, then `uv run doco incidents --latest`.

## Review and decide

- **Decisions D16 to D19** in `docs/DECISIONS.md` are `Proposed`. Look hardest at D18: no test checks that taxi zones are unique,
  because the fault catalog defines F06 as silent.
- **`docs/plans/phase-2.md`** is a draft. Its questions 1 to 3 change the design: who builds the diff, a stricter patch policy than
  `ARCHITECTURE.md` section 9, and whether the model may write its own SQL in phase 2.
- **Sign off phase 1** in `docs/PROGRESS.md`, then merge `phase-1` into `main` yourself. Nothing has been pushed.
