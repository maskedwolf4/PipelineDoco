# Phase 3: RAG, evals and guardrails

**Result:** one command reports the fix rate, wrong-fix rate and cost, with and without RAG.

This is the most important phase. Your resume numbers come from here.

**Read first:** `ARCHITECTURE.md` sections 9 to 11, and all of `docs/EVALS.md`.

## Owner tasks

- [ ] Write or carefully edit 10 to 15 runbooks in `knowledge/runbooks/`
- [ ] Write about 50 retrieval questions, each with the document that should be found
- [ ] Create the 18 holdout cases in `evals/holdout/` without a coding agent
- [ ] Run `make eval-holdout` at the end and record the result (P3-9)

## Build order

1. The remaining faults, F04 to F12, and the benign case B01
2. The three silent-failure checks, tuned on clean data first (P3-3, P3-4)
3. Validator rules for totals and unchanged past days, and guard cases that attack them (P3-5, P3-6)
4. Eval runner and report format, then a first dev run without RAG as the baseline
5. Knowledge base: ingestion, hybrid search in Qdrant, `search_knowledge` tool (P3-1)
6. Retrieval eval for dense, keyword and hybrid search (P3-2)
7. Dev run with RAG and the comparison (P3-7, P3-8)
8. Read every failed case, fix general causes and run again

## Design notes

- Build the eval before RAG. Otherwise you cannot tell whether RAG helped.
- If RAG does not improve the result, keep the finding and report it.
- Judge a fix by comparing output tables. Use an LLM judge only for the quality of the written diagnosis.
- Sort failures by cause: detection, triage, retrieval, diagnosis, patch or validator.
- Lower the wrong-fix rate before raising the fix rate.

## Not in this phase

Fine-tuning, the API and the dashboard.
