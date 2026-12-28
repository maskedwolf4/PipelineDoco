# Owner to-do list

Only you can do these. The lead adds to this list as work goes on. Results so far are **dev set only**.

## Needed before live cases can run

1. **LLM access.** Blocks P2-2, P2-3, P2-6, P3-7, P3-8, P4-2 (prompted model), P4-7 and P5-2.
   In `.env`, set `GROQ_API_KEY` and `LLM_PRIMARY_MODEL`, then set a spending limit in the provider's console.
   Optional fallback: `LLM_FALLBACK_MODEL` and `AWS_REGION`, with AWS credentials that may call Bedrock.
2. **The `.claude/` folder.** `START_HERE.md` lists `.claude/agents/`, `.claude/skills/phase/` and `.claude/settings.json`,
   but the folder is not in this checkout. File managers hide it, so it was probably missed when copying. Without it there are
   no permission rules protecting the owner-only files, and the lead uses general-purpose agents with the role written in the brief.

## Optional

- **Databricks (P1-7, not blocking).** Set `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `DATABRICKS_HTTP_PATH` in `.env`.

## Manual cases

- **P1-8.** Explain each dbt model and each fault out loud without notes.
