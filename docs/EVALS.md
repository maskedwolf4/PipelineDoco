# PipelineDoco evals

The resume numbers come from this file, so its rules matter more than any single feature.

## Test set

The fault types are in `evals/golden/fault_catalog.toml`: 12 faults and 1 benign change.

| Group | Types | Variants each | Total | Dev | Holdout |
|---|---|---|---|---|---|
| Correct action is `fix` | 5 | 6 | 30 | 20 | 10 |
| Correct action is `retry` | 2 | 3 | 6 | 4 | 2 |
| Correct action is `escalate` | 5 | 3 | 15 | 10 | 5 |
| Benign, no action needed | 1 | 4 | 4 | 3 | 1 |
| **Total** | **13** | | **55** | **37** | **18** |

- **Dev** cases are for daily work.
- **Holdout** cases are run by the project owner, at the end of Phase 3 and before publishing. Coding agents must not read them.
- After a holdout run, do not tune on its failures. If you do, replace those cases with new ones.

## Metrics

| Metric | Definition |
|---|---|
| `fix_rate` | Correct fixes ÷ cases whose correct action is `fix` |
| `wrong_fix_rate` | Wrong pull requests ÷ all pull requests opened |
| `triage_accuracy` | Cases with the correct action ÷ all fault cases |
| `silent_recall` | Silent faults detected ÷ all silent faults |
| `false_alarm_rate` | Benign cases that raised an incident ÷ all benign cases |
| `cost_per_incident_usd` | Mean LLM cost per case |
| `median_seconds` | Median time from incident to outcome |

**A fix is correct** when the patched pipeline produces the same mart tables as a clean run. The patch text does not need to match a reference. A pull request is wrong if its output differs, or if the correct action was not `fix`.

Always report counts with rates, for example `15 of 20 (75%)`. With 20 cases, one case moves the rate by 5 points, so do not claim an improvement from a single case.

## Report format

Each run writes `evals/reports/<timestamp>-<split>-<variant>.json`:

```json
{
  "git_sha": "...",
  "split": "dev",
  "variant": "rag",
  "model": "...",
  "cases": 37,
  "metrics": {
    "fix_rate": null,
    "wrong_fix_rate": null,
    "triage_accuracy": null,
    "silent_recall": null,
    "false_alarm_rate": null,
    "cost_per_incident_usd": null,
    "median_seconds": null
  },
  "results": []
}
```

`doco eval report --latest --split dev --max-stale-commits 0` fails if agent code has changed since the report was made. This prevents quoting old numbers.

## Comparisons to publish

1. Agent with RAG against agent without RAG
2. Triage: logistic regression, prompted LLM and fine-tuned model
3. Dev against holdout
4. The agent on at least one public benchmark, such as ADE-bench or pipeline-triage-bench

## Retrieval eval

About 50 questions, each with the document that should be found. Report `hit_at_5` for dense only, keyword only and hybrid search.

## Triage dataset split

- **Training:** 5 small dbt projects × 10 fault types × 20 variants = 1,000 examples
- **Unseen project:** the taxi project never appears in training
- **Unseen fault types:** F04 and F09 never appear in training
- `doco dataset stats` lists any example that breaks these rules under `leakage`

Report the score on seen data next to both unseen scores. A large gap means the model learned templates, not failures.
