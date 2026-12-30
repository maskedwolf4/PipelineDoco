"""Scores the triage models on examples they never saw. A partial score is never shown as one."""

import hashlib
import json
import re
import time
from collections.abc import Callable, Mapping, Sequence
from statistics import fmean, median
from typing import Any, Literal, get_args

from pipelinedoco.adapters import git, postgres, warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import TriageExample, TriagePrediction
from pipelinedoco.triage import models

ModelName = Literal["tfidf_logreg", "prompted_llm", "finetuned"]
MODELS: tuple[ModelName, ...] = get_args(ModelName)
TEST_SPLITS = ("seen", "unseen_project", "unseen_fault_types")
UNSEEN = TEST_SPLITS[1:]
BATCH = 15
TIE = 0.05  # closer than this, 40 examples cannot tell two models apart
DATASET = warehouse.REPO / "evals/triage/dataset.jsonl"
POINTER = warehouse.REPO / "evals/triage/dataset.jsonl.dvc"
PREDICTIONS = warehouse.REPO / "evals/triage/predictions"
# Everything that decides an answer or a score. Not triage/__init__.py, which only uses the winner.
PROTOCOL_PATHS = (
    "src/pipelinedoco/triage/dataset",
    "src/pipelinedoco/triage/evaluation.py",
    "src/pipelinedoco/triage/models.py",
    "src/pipelinedoco/triage/text.py",
    "src/pipelinedoco/triage/train.py",
    "evals/triage/dataset.jsonl.dvc",
)


def load_examples() -> list[TriageExample]:
    from pipelinedoco.triage import dataset  # imports the generator, which `doco heal` never needs

    return dataset.load()


def dataset_md5() -> str:
    return hashlib.md5(DATASET.read_bytes(), usedforsecurity=False).hexdigest()


def protocol() -> str:
    return git.code_id(PROTOCOL_PATHS)[:16]


def not_frozen() -> list[str]:
    """Why a score would not belong to the committed code and data."""
    problems = [f"{path} is not committed" for path in git.uncommitted(PROTOCOL_PATHS)]
    if not POINTER.exists() or f"md5: {dataset_md5()}" not in POINTER.read_text():
        problems.append("The dataset is not the one that its .dvc file names")
    return problems


def score(
    examples: Sequence[TriageExample], predictions: Sequence[TriagePrediction]
) -> dict[str, Any]:
    """Macro-F1 over the labels that occur in the truth, and truth -> answer -> count."""
    confusion = {
        truth: dict.fromkeys(models.LABELS, 0)
        for truth in models.LABELS
        if any(example.label == truth for example in examples)
    }
    for example, prediction in zip(examples, predictions, strict=True):
        confusion[example.label][prediction.action] += 1
    f1 = [
        2 * row[label] / (sum(row.values()) + sum(other[label] for other in confusion.values()))
        for label, row in confusion.items()
    ]
    return {
        "macro_f1": round(fmean(f1), 4) if f1 else None,
        "correct": sum(row[label] for label, row in confusion.items()),
        "of": len(examples),
        "confusion": confusion,
    }


def choose(rows: Mapping[str, Mapping[str, Any]]) -> str:
    """The best mean score on the two unseen sets. Within a tie the cheaper, then the faster."""
    means = {name: fmean(row[split]["macro_f1"] for split in UNSEEN) for name, row in rows.items()}
    best = max(means.values())
    # Rounded, or a difference of exactly 0.05 would depend on how floats are stored.
    tied = [name for name, mean in means.items() if round(best - mean, 6) <= TIE]
    return min(tied, key=lambda name: (rows[name]["usd_per_1000"], rows[name]["ms_per_example"]))


def _test_examples() -> list[TriageExample]:
    """In one fixed mixed order, so that a batch does not hold only one kind of failure."""
    chosen = [example for example in load_examples() if example.split in TEST_SPLITS]
    return sorted(chosen, key=lambda example: hashlib.sha256(example.id.encode()).hexdigest())


def _saved(name: str, version: str) -> list[dict[str, Any]]:
    path = PREDICTIONS / f"{version}-{name}.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def _predictor(
    name: ModelName, version: str
) -> tuple[Callable[[list[str]], list[TriagePrediction]], str]:
    """How to ask this model, and exactly which one it is."""
    if name == "prompted_llm":
        if client.mode() != "live":
            raise ValueError("Mock answers are never scored: this needs LLM_MODE=live")
        return (lambda texts: models.ask_llm(texts)), client.only_model()
    artifact, run_id = models.load_artifact(name, version)
    if name == "finetuned":
        return (lambda texts: models.predict_bert(artifact, texts)), run_id
    return (lambda texts: models.predict_tfidf(artifact, texts)), run_id


def run(name: ModelName) -> dict[str, Any]:
    """Ask one model about every test example. Each batch is saved, so a second run goes on."""
    if problems := not_frozen():
        raise ValueError("; ".join(problems))
    version = protocol()
    examples = _test_examples()
    saved = _saved(name, version)
    done = {row["id"] for row in saved}
    pending = [example for example in examples if example.id not in done]
    result = {"model": name, "protocol": version, "of": len(examples)}
    if not pending:
        return {"status": "complete", **result, "scored": len(done)}

    predict, source = _predictor(name, version)
    if others := {row["source"] for row in saved} - {source}:
        raise ValueError(f"{', '.join(others)} gave the first answers, {source} cannot go on")
    if name != "prompted_llm":
        predict([pending[0].text])  # loads the model, so that loading is not timed
    PREDICTIONS.mkdir(parents=True, exist_ok=True)
    for start in range(0, len(pending), BATCH):
        batch = pending[start : start + BATCH]
        # shortcut: the cost is what the day's total grew by, so it is too high if something else
        # calls a model meanwhile. Return the cost from the client when several processes run
        before = postgres.llm_spend(None)[1] if name == "prompted_llm" else 0.0
        started = time.monotonic()
        try:
            predictions = predict([example.text for example in batch])
        except (client.BudgetExceeded, client.LlmError, client.InvalidReply) as exc:
            return {"status": "incomplete", **result, "scored": len(done), "reason": str(exc)}
        ms = (time.monotonic() - started) * 1000 / len(batch)
        after = postgres.llm_spend(None)[1] if name == "prompted_llm" else 0.0
        usd = after - before if after >= before else after  # a new day started in between
        rows = [
            {
                "id": example.id,
                **prediction.model_dump(),
                "ms": round(ms, 3),
                "usd": usd / len(batch),
                "source": source,
            }
            for example, prediction in zip(batch, predictions, strict=True)
        ]
        with (PREDICTIONS / f"{version}-{name}.jsonl").open("a") as file:
            file.write("".join(json.dumps(row) + "\n" for row in rows))
        done.update(example.id for example in batch)
    return {"status": "complete", **result, "scored": len(done)}


def _rule(example: TriageExample) -> TriagePrediction | None:
    action = models.hard_rule(example.failure_kind, example.failed_node, example.schema_diff)
    return TriagePrediction(action=action, confidence=1) if action else None


def _by_split(
    examples: list[TriageExample], answers: Mapping[str, TriagePrediction]
) -> dict[str, Any]:
    def scored(chosen: list[TriageExample]) -> dict[str, Any]:
        return score(chosen, [answers[example.id] for example in chosen])

    result = {split: scored([e for e in examples if e.split == split]) for split in TEST_SPLITS}
    # Only here does the model's answer count: a rule decides all the others.
    return {**result, "open": scored([e for e in examples if _rule(e) is None])}


def report() -> dict[str, Any]:
    """Every model side by side. `choice` stays empty until all of them are measured."""
    examples = _test_examples()
    if not examples:
        raise ValueError("The dataset has no test examples")
    version = protocol()
    rows: dict[str, dict[str, Any]] = {}
    for name in MODELS:
        saved = {row["id"]: row for row in _saved(name, version)}
        count = {"scored": len(saved), "of": len(examples)}
        if saved.keys() != {example.id for example in examples}:
            rows[name] = {"status": "not_measured", **count}
            continue
        answers = {
            key: TriagePrediction(action=row["action"], confidence=row["confidence"])
            for key, row in saved.items()
        }
        rows[name] = {
            "status": "measured",
            **count,
            **_by_split(examples, answers),
            "usd_per_1000": round(fmean(row["usd"] for row in saved.values()) * 1000, 4),
            "ms_per_example": round(median(row["ms"] for row in saved.values()), 3),
            "source": next(iter(saved.values()))["source"],
        }
    problems = not_frozen()
    problems += [f"{name} is not measured" for name in MODELS if "seen" not in rows[name]]
    choice = None if problems else choose(rows)

    default = TriagePrediction(action="fix", confidence=1)
    rows["rules"] = {  # what the agent did before it had a model, for reference only
        "status": "reference",
        **_by_split(examples, {e.id: _rule(e) or default for e in examples}),
        "usd_per_1000": 0.0,
        "ms_per_example": 0.0,
    }
    files = PREDICTIONS.glob("*.jsonl")
    versions = {found[1] for file in files if (found := re.match(r"([0-9a-f]+)-", file.name))}
    return {
        "status": "incomplete" if problems else "complete",
        "problems": problems,
        "protocol": version,
        "earlier_protocols": len(versions - {version}),
        "choice": choice,
        "models": rows,
        **{s: {name: row[s] for name, row in rows.items() if s in row} for s in UNSEEN},
    }
