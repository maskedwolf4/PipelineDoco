# Phase 4: Fine-tuning and MLOps

**Result:** an honest comparison of three triage models, with the best one registered and monitored.

If time runs short, skip this phase and go to Phase 5. The project is still complete without it.

**Read first:** `ARCHITECTURE.md` sections 12 and 14, and the triage section of `docs/EVALS.md`.

## Owner tasks

- [ ] Choose five small, openly licensed dbt projects for training data, not including the taxi project
- [ ] Run the training notebook on a Colab or Kaggle GPU, if a GPU is needed
- [ ] Read 50 generated examples and check the labels by hand
- [ ] At the end, write down why the champion won, or why fine-tuning did not help (P4-8)

## Build order

1. Dataset generator: inject faults into the five projects and save the error, schema diff and label
2. Leakage checks for near-duplicates, the unseen project and the unseen fault types (P4-1)
3. Baseline 1: TF-IDF with logistic regression
4. Baseline 2: prompted LLM with a fixed prompt
5. Fine-tuned model, logged in MLflow, with the dataset versioned in DVC
6. One report with scores on seen data, the unseen project and unseen fault types (P4-2, P4-3)
7. Register the winner as `champion` and load it in the agent (P4-4)
8. Fallback to the prompted LLM when the model is down or unsure (P4-7)
9. Drift check on recent incidents (P4-5, P4-6)
10. Run the dev eval again and compare the whole system before and after

## Design notes

- Choose the winner on unseen data, then on cost and speed.
- Start with a small text classifier that runs on a CPU. Try LoRA on a small language model only if there is a clear reason, and record that reason.
- Escalating when a fix was possible costs time. Fixing when it should escalate costs trust. Report the confusion matrix, not only F1.
- Real error logs vary more than generated ones. Rewrite some messages and add noise.

## Not in this phase

Automatic retraining. A drift alert that a person acts on is enough.
