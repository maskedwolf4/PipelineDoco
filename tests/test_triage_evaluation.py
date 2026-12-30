"""Scoring, resuming and the report, on handmade examples and without any model call."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from test_triage_models import examples
from typer.testing import CliRunner

from pipelinedoco.adapters import git, postgres
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import TriageExample, TriagePrediction
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.triage import evaluation, models


def said(*actions: str) -> list[TriagePrediction]:
    return [TriagePrediction.model_validate({"action": a, "confidence": 0.9}) for a in actions]


@pytest.fixture
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> list[TriageExample]:
    """20 examples: 2 for training, and 18 to score. The code counts as committed."""
    found = [
        *examples(1)[:2],
        *(e for split in evaluation.TEST_SPLITS for e in examples(2, split)),
    ]
    monkeypatch.setattr(evaluation, "PREDICTIONS", tmp_path)
    monkeypatch.setattr(evaluation, "load_examples", lambda: found)
    monkeypatch.setattr(evaluation, "not_frozen", lambda: [])
    monkeypatch.setattr(git, "code_id", lambda paths: "a" * 64)
    monkeypatch.setattr(models, "load_artifact", lambda kind, protocol: (b"model", "run-1"))
    monkeypatch.setattr(postgres, "llm_spend", lambda incident_id: (0.0, 0.0))
    monkeypatch.setenv("LLM_MODE", "live")
    monkeypatch.setenv("LLM_PRIMARY_MODEL", "fake")
    monkeypatch.delenv("LLM_FALLBACK_MODEL", raising=False)
    return found


def always(action: str) -> Callable[..., list[TriagePrediction]]:
    return lambda *args: said(*[action] * len(args[-1]))


def score_local(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(models, "predict_tfidf", always("fix"))
    monkeypatch.setattr(models, "predict_bert", always("escalate"))
    assert evaluation.run("tfidf_logreg")["status"] == "complete"
    assert evaluation.run("finetuned")["status"] == "complete"


def report() -> tuple[int, dict[str, Any]]:
    result = CliRunner().invoke(app, ["triage-eval", "report", "--json"])
    return result.exit_code, json.loads(result.stdout)


def test_macro_f1_matches_a_hand_count() -> None:
    truth = examples(2)[:5]  # retry, fix, escalate, retry, fix
    result = evaluation.score(truth, said("retry", "fix", "fix", "fix", "fix"))
    # retry: precision 1, recall 1/2, F1 2/3. fix: precision 2/4, recall 1, F1 2/3. escalate: 0.
    assert result["macro_f1"] == pytest.approx(4 / 9, abs=1e-4)
    assert (result["correct"], result["of"]) == (3, 5)
    assert result["confusion"]["escalate"] == {"retry": 0, "fix": 1, "escalate": 0}
    # A label that is only predicted, never true, is not averaged in.
    assert evaluation.score(truth[:1], said("retry"))["macro_f1"] == 1


def test_report_is_incomplete_without_llm_scores(
    data: list[TriageExample], monkeypatch: pytest.MonkeyPatch
) -> None:
    score_local(monkeypatch)
    code, shown = report()
    assert (code, shown["status"], shown["choice"]) == (1, "incomplete", None)
    assert shown["models"]["prompted_llm"] == {"status": "not_measured", "scored": 0, "of": 18}
    assert "macro_f1" in shown["models"]["tfidf_logreg"]["seen"]
    assert set(shown["unseen_project"]) == {"tfidf_logreg", "finetuned", "rules"}


def test_complete_report_has_all_scores(
    data: list[TriageExample], monkeypatch: pytest.MonkeyPatch
) -> None:
    score_local(monkeypatch)
    monkeypatch.setattr(models, "ask_llm", lambda texts: said(*["fix"] * len(texts)))
    assert evaluation.run("prompted_llm")["scored"] == 18
    code, shown = report()
    assert (code, shown["status"]) == (0, "complete")
    assert shown["choice"] in evaluation.MODELS
    for name in (*evaluation.MODELS, "rules"):
        row = shown["models"][name]
        assert {*evaluation.TEST_SPLITS, "open", "usd_per_1000", "ms_per_example"} <= set(row)
        assert shown["unseen_fault_types"][name] == row["unseen_fault_types"]


def test_uncommitted_code_makes_the_report_incomplete(
    data: list[TriageExample], monkeypatch: pytest.MonkeyPatch
) -> None:
    score_local(monkeypatch)
    monkeypatch.setattr(models, "ask_llm", lambda texts: said(*["fix"] * len(texts)))
    evaluation.run("prompted_llm")
    monkeypatch.setattr(evaluation, "not_frozen", lambda: ["models.py is not committed"])
    code, shown = report()
    assert (code, shown["problems"]) == (1, ["models.py is not committed"])
    with pytest.raises(ValueError, match="not committed"):
        evaluation.run("tfidf_logreg")


def test_llm_baseline_resumes_after_a_limit(
    data: list[TriageExample], monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []

    def once(texts: list[str]) -> list[TriagePrediction]:
        if asked:
            raise client.LlmError("groq: daily limit")
        asked.extend(texts)
        return said(*["fix"] * len(texts))

    monkeypatch.setattr(models, "ask_llm", once)
    stopped = evaluation.run("prompted_llm")
    assert (stopped["status"], stopped["scored"], stopped["of"]) == ("incomplete", 15, 18)
    assert "daily limit" in stopped["reason"]
    _, shown = report()
    assert shown["models"]["prompted_llm"] == {"status": "not_measured", "scored": 15, "of": 18}

    def rest(texts: list[str]) -> list[TriagePrediction]:
        asked.extend(texts)
        return said(*["fix"] * len(texts))

    monkeypatch.setattr(models, "ask_llm", rest)
    # Another language model must not finish what the first one began.
    monkeypatch.setenv("LLM_PRIMARY_MODEL", "other")
    with pytest.raises(ValueError, match="fake"):
        evaluation.run("prompted_llm")
    monkeypatch.setenv("LLM_PRIMARY_MODEL", "fake")
    assert evaluation.run("prompted_llm")["status"] == "complete"
    assert sorted(asked) == sorted(e.text for e in data if e.split != "train")


def test_mock_answers_are_never_scored(
    data: list[TriageExample], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LLM_MODE", "mock")
    with pytest.raises(ValueError, match="LLM_MODE=live"):
        evaluation.run("prompted_llm")
    assert not list(evaluation.PREDICTIONS.iterdir())


def test_changed_prompt_starts_again(
    data: list[TriageExample], monkeypatch: pytest.MonkeyPatch
) -> None:
    prompt_file = Path(models.__file__).relative_to(git.warehouse.REPO)
    assert str(prompt_file) in evaluation.PROTOCOL_PATHS
    score_local(monkeypatch)
    monkeypatch.setattr(git, "code_id", lambda paths: "b" * 64)
    _, shown = report()
    assert shown["earlier_protocols"] == 1
    assert shown["models"]["tfidf_logreg"]["scored"] == 0


def test_choice_rule_prefers_the_cheaper_on_a_tie() -> None:
    def row(project: float, faults: float, usd: float, ms: float) -> dict[str, Any]:
        return {
            "unseen_project": {"macro_f1": project},
            "unseen_fault_types": {"macro_f1": faults},
            "usd_per_1000": usd,
            "ms_per_example": ms,
        }

    good, near = row(0.9, 0.7, 0.4, 300), row(0.8, 0.7, 0, 5)
    assert evaluation.choose({"a": good, "b": near}) == "b"  # 0.05 apart is a tie
    assert evaluation.choose({"a": good, "b": row(0.8, 0.69, 0, 5)}) == "a"
    assert evaluation.choose({"a": near, "b": row(0.7, 0.8, 0, 1)}) == "b"  # then the faster
