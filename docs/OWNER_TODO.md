# Owner to-do list

Only you can do these. The lead adds to this list as work goes on. Results so far are **dev set only**.

## Needed soon

1. **LLM access: done for phase 2.** The key works, and the lead set the model and its prices in `.env` (D25).
   - Set a spending limit in Groq's console, as a second line of defence behind the budget in `.env`.
   - **New Groq key:** put it into `.env` when the lead says that all code is done, not before. The limits (200,000 tokens and 100 requests a day)
     belong to the organization, so a second key of the same account does not add any.
   - Optional fallback: `LLM_FALLBACK_MODEL`, its two prices and `AWS_REGION`, with AWS credentials that may call Bedrock.
2. **The `.claude/` folder.** `START_HERE.md` lists `.claude/agents/`, `.claude/skills/phase/` and `.claude/settings.json`,
   but the folder is not in this checkout. File managers hide it, so it was probably missed when copying. Without it there are
   no permission rules protecting the owner-only files, and the lead uses general-purpose agents with the role written in the brief.

## Optional

- **Databricks (P1-7, not blocking).** Set `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `DATABRICKS_HTTP_PATH` in `.env`.

## Manual cases

- **P1-8.** Explain each dbt model and each fault out loud without notes. The models are in `pipeline/models/`, the faults in
  `src/pipelinedoco/faults/__init__.py`. To see one break: `uv run doco scenario F01 --seed 1`, then `uv run doco incidents --latest`.
- **P2-7.** Review one real pull request on GitHub.
  1. Merge `phase-2` into `main` and push `main`. The command refuses to run from a commit that is not on GitHub's `main`,
     because the pull request would publish your local commits.
  2. Protect `main` on GitHub so that it needs your review.
  3. Create a fine-grained token for this one repository, with write access to contents and pull requests. In `.env`, set
     `GITHUB_TOKEN`, and `GITHUB_REPO=maskedwolf4/PipelineDoco`.
  4. On `main`, run `LLM_MODE=live uv run doco scenario F01 --seed 1 --heal --pr-mode github --json`. It costs less than one cent.
     This path was only tested against a stand-in for GitHub, so the first real run may show something new.
  5. Open the address in `pr_url`. Check that you agree with the diagnosis and that the change fits it.
  6. **Close it without merging.** The fault exists only in your local test data. On clean data, the merged change would break the pipeline.
- **Once on every new machine:** `make up`, then `uv run doco kb load`. Without it the agent works, but without any documents, and
  `ARCHITECTURE.md` section 6 does not list this command yet.
- **After every update of the code,** run `uv run doco reset` once before `doco heal`. An older healthy run lacks new measurements, and
  every honest repair would then be refused.
- **P3-9.** Write 18 hidden cases yourself in `evals/holdout/cases.toml`, without a coding agent. Use two cases each for F01, F02, F03,
  F04 and F06, and one each for F05, F07 to F12 and B01. The seeds must be higher than those of the dev cases: 5 and 6 for the faults
  with two cases, 3 for those with one, and 4 for B01. The format:

  ```toml
  [[case]]
  fault = "F01"
  seed = 5
  ```

  When phase 3 is built, run `make eval-holdout` and write the result into `docs/PROGRESS.md`.
- **Optional clean-up.** Every local healing leaves a branch `doco/heal-...` and a description in `.doco/prs/`. Look at one, then delete them:
  `git branch --list 'doco/*' --format='%(refname:short)' | xargs git branch -D`

## Review and decide

- **Review the knowledge base drafts.** All were written by a coding agent that did not see the fault list, and are marked
  "Draft, needs owner review". In each file that you have checked, replace that line with "Reviewed by the owner". A changed file needs
  `uv run doco kb load` (about 4 minutes), and any edit in `knowledge/`, also of that first line, makes the evaluation report outdated, so review them **before** the full evaluation if you want changes to count.
  - `knowledge/runbooks/` (12 files). Look hardest at the "Ask the owner when" sections: they set when the agent should stop.
  - `knowledge/incidents/` (10 invented examples).
  - `evals/retrieval_questions.toml` (50 questions). About 12 of them share many words with their answer, which makes them easy.
- **Decisions D16 to D19** in `docs/DECISIONS.md` are `Proposed`. Look hardest at D18: no test checks that taxi zones are unique,
  because the fault catalog defines F06 as silent.
- **Decisions D20 to D51** are `Proposed` too, apart from D34 and D43. Look hardest at these:
  - D21: a patch may only change existing `.sql` models. This is stricter than `ARCHITECTURE.md` section 9.
  - D27, D29 and D32: what the automatic checks cannot catch. When you review a pull request, look for results written in as numbers,
    conditions on a date or on chance, new or retyped columns, and text that does not belong there. Also look at the source column
    names that are listed: whoever names a source column can speak to the step that writes the patch.
  - `ARCHITECTURE.md` section 3 says that a failed retry "is fixed only if the cause is clearly in the code". It is built more
    strictly: a failed retry always escalates. Correct the sentence, or say that you want the other behaviour.
  - D35 and D41: plain code sends silent source changes and removed columns to a person, whatever the model says.
  - D36: why the wrong-fix rate looks better here than it would in real life.
  - D28: a healing that stopped because of a bad key or the budget is final for that incident.
- **Sign off phases 1 and 2** in `docs/PROGRESS.md`. Both are merged into `main` already. Nothing has been pushed.
- **Phase 3 stays "built, not final"** with the small evaluation (D43). If you ever want the full number: steps at the end of
  `docs/plans/phase-3.md`.
- **Accept the five dbt projects** for the training data: section 2 of `docs/plans/phase-4.md` lists them with licence and commit. The lead uses them
  unless you name others.
- **Triage data and models (P4-8).**
  1. Read 50 examples and check their labels: `shuf -n 50 evals/triage/dataset.jsonl`.
  2. Read D48. Two of the three test groups are close to the training data, so only `unseen_fault_types` tells you much.
  3. After the language model has been scored, run `uv run doco triage-eval report --json` and write down why the champion won.
- **P5-9.** Someone who has not seen the project sits at this laptop, opens `http://127.0.0.1:3000`, breaks the pipeline and watches it recover.
  Start it with `make app` and `npm --prefix web run dev`. Give no help, and note where they hesitate.
- **P5-10.** Run one public benchmark, and put its command, date and score into `README.md`.
- **Holdout result.** After you have run it, put it into `README.md`. Until then the README shows no rates.
- **Decide on a login page.** The dashboard has none for Supabase, so it cannot be used on a public address yet. `docs/phases/phase-5.md` names Supabase login in step 2; the API part is built.
- **Deployment, only if you want it.** The checklist and the monthly cost (about $100) are in section 8 of `docs/plans/phase-5.md`.
- **Look at the open questions** at the end of `docs/plans/phase-4.md` and `docs/plans/phase-5.md`. The defaults are used until you say otherwise.
