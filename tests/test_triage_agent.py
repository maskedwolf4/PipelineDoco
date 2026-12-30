"""The registered champion inside the agent: rules first, then the champion, the LLM, a default."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_agent_graph import DIAGNOSIS, Agent, agent  # noqa: F401 - pytest needs the fixture here
from test_git_adapter import repo  # noqa: F401 - the agent fixture needs it
from test_triage_models import examples
from typer.testing import CliRunner

from pipelinedoco import triage
from pipelinedoco.adapters import mlflow as registry
from pipelinedoco.adapters import warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import TriagePrediction
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.triage import evaluation, models

REAL_CHOOSE = triage.choose
SURE = "error: Binder Error: Referenced column COL not found, step z"
INCIDENT = "an-incident"


@pytest.fixture
def tracking(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """An empty registry of its own."""
    uri = f"sqlite:///{tmp_path / 'mlflow.db'}"
    monkeypatch.setenv("MLFLOW_TRACKING_URI", uri)
    monkeypatch.setattr(models, "MLRUNS", tmp_path)
    monkeypatch.delenv("TRIAGE_MIN_CONFIDENCE", raising=False)
    triage._champion.cache_clear()
    yield uri
    triage._champion.cache_clear()


@pytest.fixture
def asked(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """A language model that says `escalate`. Returns what it was asked."""
    texts: list[str] = []

    def ask(given: list[str], incident_id: str | None = None) -> list[TriagePrediction]:
        assert incident_id == INCIDENT
        texts.extend(given)
        return [TriagePrediction(action="escalate", confidence=0.4)]

    monkeypatch.setattr(models, "ask_llm", ask)
    return texts


def train(tmp_path: Path, kind: str = "tfidf_logreg") -> str:
    """The ID of a finished run with a small handmade model."""
    store, experiment = models.tracking()
    run_id = str(store.create_run(experiment, tags={"kind": kind}).info.run_id)
    (tmp_path / "model.bin").write_bytes(models.train_tfidf(examples()))
    store.log_artifact(run_id, str(tmp_path / "model.bin"))
    store.set_terminated(run_id)
    return run_id


def rows(llm: float | None, **local: str) -> dict[str, Any]:
    """A report of `triage-eval`. Without a number, the language model is not measured."""

    def row(score: float, source: str, usd: float) -> dict[str, Any]:
        unseen = {split: {"macro_f1": score} for split in evaluation.UNSEEN}
        return {**unseen, "usd_per_1000": usd, "ms_per_example": 1.0, "source": source}

    found = {name: row(0.6, run_id, 0) for name, run_id in local.items()}
    found["finetuned"] = row(0.4, "never-loaded", 0)
    if llm is None:
        found["prompted_llm"] = {"status": "not_measured", "scored": 0, "of": 120}
    else:
        found["prompted_llm"] = row(llm, "some-model", 0.1)
    return {
        "problems": ["prompted_llm is not measured"] if llm is None else [],
        "choice": None if llm is None else evaluation.choose(found),
        "protocol": "abc",
        "models": found,
    }


def register(monkeypatch: pytest.MonkeyPatch, report: dict[str, Any]) -> dict[str, Any]:
    monkeypatch.setattr(evaluation, "report", lambda: report)
    return triage.register()


def doco(*args: str) -> Any:
    return CliRunner().invoke(app, [*args, "--json"])


@pytest.mark.parametrize(
    ("kind", "node", "diff", "route"),
    [
        ("source_missing", "raw.t", {}, "retry"),
        ("silent_drift", "raw.t", {}, "escalate"),
        ("model_error", "stg_trips", {"raw.t": {"removed": {"x": "INT"}}}, "escalate"),
    ],
)
def test_a_hard_rule_beats_the_model(
    agent: Agent,  # noqa: F811 - its model says `fix`
    kind: str,
    node: str,
    diff: dict[str, object],
    route: str,
) -> None:
    agent.incident |= {"failure_kind": kind, "failed_node": node, "schema_diff": diff}
    values, _ = agent.run("decide")
    assert values["route"] == route
    assert (values["triage"]["action"], values["triage"]["source"]) == (route, "rule")


def decide_with(monkeypatch: pytest.MonkeyPatch, action: str) -> list[str]:
    texts: list[str] = []

    def choose(text: str, incident_id: str) -> triage.Decision:
        texts.append(text)
        return triage.Decision.model_validate(
            {"action": action, "confidence": 0.9, "source": "finetuned", "version": "3"}
            | {"reason": "the champion\0"}
        )

    monkeypatch.setattr(triage, "choose", choose)
    return texts


def test_diagnosis_can_still_escalate(agent: Agent, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: F811
    [texts] = [decide_with(monkeypatch, "fix")]
    agent.replies["diagnose"] = DIAGNOSIS | {"fix_in_code": False}
    values, after = agent.run("diagnose")
    assert values["triage"]["action"] == "fix"
    assert values["route"] == "escalate"
    assert after == ("validate",)
    [text] = texts
    assert text.startswith("kind: model_error\nerror: Binder Error")
    assert text.endswith("source: removed DOUBLE; added DOUBLE")
    assert "fare_am" not in text
    assert "\0" not in values["triage"]["reason"]  # Postgres cannot store it


def test_escalate_never_becomes_fix(agent: Agent, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: F811
    decide_with(monkeypatch, "escalate")
    values, after = agent.run("diagnose")
    assert DIAGNOSIS["fix_in_code"] is True
    assert values["route"] == "escalate"
    assert after == ("validate",)


def test_no_change_and_no_baseline_read_differently(
    agent: Agent,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """As in the training data, where `unchanged` and `unknown` are two different words."""
    texts = decide_with(monkeypatch, "fix")
    for diff in ({}, None):
        agent.incident["schema_diff"] = diff
        agent.run("decide")
    assert [text.rpartition("source: ")[2] for text in texts] == ["unchanged", "unknown"]


def test_champion_decides_and_is_loaded_once(
    tracking: str, asked: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TRIAGE_MIN_CONFIDENCE", "0.34")
    register(monkeypatch, rows(None, tfidf_logreg=train(tmp_path)))
    decision = triage.choose(SURE, INCIDENT)
    assert (decision.action, decision.source, decision.version) == ("fix", "tfidf_logreg", "1")
    monkeypatch.setattr(models, "tracking", lambda: pytest.fail("it was loaded again"))
    assert triage.choose(SURE, INCIDENT) == decision
    assert asked == []
    assert triage.settings() == {
        "TRIAGE_CHAMPION": "tfidf_logreg 1",
        "TRIAGE_MIN_CONFIDENCE": "0.34",
    }


def test_low_confidence_asks_the_llm(
    tracking: str, asked: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TRIAGE_MIN_CONFIDENCE", "1")
    register(monkeypatch, rows(None, tfidf_logreg=train(tmp_path)))
    decision = triage.choose(SURE, INCIDENT)
    assert (decision.action, decision.source, decision.version) == (
        "escalate",
        "prompted_llm",
        None,
    )
    assert "unsure" in decision.reason
    assert asked == [SURE]


def test_outage_is_a_refused_connection(
    tracking: str, asked: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TRIAGE_MIN_CONFIDENCE", "0.34")
    register(monkeypatch, rows(None, tfidf_logreg=train(tmp_path)))
    assert triage.choose(SURE, INCIDENT).source == "tfidf_logreg"  # so it is already loaded
    before = dict(os.environ)
    with registry.outage():
        decision = triage.choose(SURE, INCIDENT)
    assert decision.source == "prompted_llm"
    assert "refused" in decision.reason
    assert dict(os.environ) == before
    assert triage.choose(SURE, INCIDENT).source == "tfidf_logreg"


def test_triage_down_reaches_the_normal_code(
    agent: Agent,  # noqa: F811
    tracking: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(triage, "choose", REAL_CHOOSE)
    agent.replies["triage"] = {"answers": [{"number": 1, "action": "fix", "confidence": 0.7}]}
    values, _ = agent.run("decide", triage_down=True)
    assert values["triage"]["source"] == "prompted_llm"
    assert "refused" in values["triage"]["reason"]
    assert values["route"] == "fix"


@pytest.mark.parametrize("registry_is", ["missing", "empty", "broken"])
def test_nothing_that_answers_leaves_the_default(
    tracking: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, registry_is: str
) -> None:
    def fail(*args: object) -> None:
        raise client.LlmError("no provider")

    monkeypatch.setattr(models, "ask_llm", fail)
    if registry_is == "missing":
        monkeypatch.delenv("MLFLOW_TRACKING_URI")
        monkeypatch.setattr(warehouse, "REPO", tmp_path)
        monkeypatch.setattr(models, "tracking", lambda: pytest.fail("a heal made a registry"))
    if registry_is == "broken":
        (tmp_path / "mlflow.db").write_text("no database")
    decision = triage.choose(SURE, INCIDENT)
    assert (decision.action, decision.source, decision.confidence) == ("fix", "default", None)
    assert "no provider" in decision.reason


@pytest.mark.parametrize("value", ["high", "1.5", "nan", "-0.1"])
def test_wrong_threshold_is_an_error(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("TRIAGE_MIN_CONFIDENCE", value)
    with pytest.raises(ValueError, match="TRIAGE_MIN_CONFIDENCE"):
        triage.min_confidence()


def test_provisional_is_shown_and_removed(
    tracking: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id = train(tmp_path)
    monkeypatch.setattr(evaluation, "report", lambda: rows(None, tfidf_logreg=run_id))
    assert doco("model", "register").exit_code == 0
    first = json.loads(doco("model", "show", "--alias", "champion").stdout)
    assert first.keys() == {"name", "version", "kind", "provisional", "reason"}
    assert (first["name"], first["version"]) == ("triage", "1")
    assert (first["kind"], first["provisional"]) == ("tfidf_logreg", True)

    register(monkeypatch, rows(0.62, tfidf_logreg=run_id))  # a tie: the cheaper one stays
    second = json.loads(doco("model", "show").stdout)
    assert (second["version"], second["provisional"]) == ("1", False)

    for _ in range(2):  # registering the same model again makes no new version
        register(monkeypatch, rows(0.9, tfidf_logreg=run_id))
    third = json.loads(doco("model", "show").stdout)
    assert (third["version"], third["kind"], third["provisional"]) == ("2", "prompted_llm", False)


def test_llm_champion_answers_with_its_version(
    tracking: str, asked: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    register(monkeypatch, rows(0.9, tfidf_logreg=train(tmp_path)))
    decision = triage.choose(SURE, INCIDENT)
    assert (decision.source, decision.version, asked) == ("prompted_llm", "1", [SURE])
    store, _ = models.tracking()
    run_id = store.get_model_version_by_alias("triage", "champion").run_id
    kept = Path(store.download_artifacts(run_id, "prompt.txt", str(tmp_path)))
    assert kept.read_text() == models.SYSTEM
    assert store.get_run(run_id).data.params["model"] == "some-model"


def test_model_commands_without_a_scored_model(
    tracking: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    unscored = rows(None, tfidf_logreg="x") | {"problems": ["tfidf_logreg is not measured"]}
    monkeypatch.setattr(evaluation, "report", lambda: unscored)
    monkeypatch.delenv("MLFLOW_TRACKING_URI")
    monkeypatch.setattr(warehouse, "REPO", Path("/nonexistent"))
    for command, text in (("show", "doco model register"), ("register", "not measured")):
        result = doco("model", command)
        assert (result.exit_code, result.stdout) == (1, "")
        [line] = result.stderr.strip().splitlines()
        assert text in line


def test_agent_process_never_imports_torch(
    tracking: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    register(monkeypatch, rows(None, tfidf_logreg=train(tmp_path)))
    code = (
        "import sys; from pipelinedoco import agent, triage; triage.min_confidence = lambda: 0;"
        f"print(triage.choose({SURE!r}, 'x').source, 'torch' in sys.modules)"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=120, check=True
    )
    assert done.stdout.split() == ["tfidf_logreg", "False"]
