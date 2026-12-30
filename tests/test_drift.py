"""`doco drift check` on the real triage dataset, without a model or a database."""

from __future__ import annotations

import json

import pytest
from typer.testing import CliRunner

from pipelinedoco import drift
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.triage import dataset

needs_dataset = pytest.mark.skipif(
    not dataset.DATASET.exists(), reason="run `doco dataset build` first"
)
SEEDS = range(20)


@needs_dataset
def test_none_rarely_alarms() -> None:
    assert sum(bool(drift.check("none", seed)["drift_detected"]) for seed in SEEDS) <= 2


@needs_dataset
def test_shifted_always_alarms() -> None:
    assert all(drift.check("shifted", seed)["drift_detected"] for seed in SEEDS)


@needs_dataset
def test_check_prints_what_was_compared() -> None:
    result = CliRunner().invoke(app, ["drift", "check", "--simulate", "shifted", "--json"])

    assert result.exit_code == 0, result.stderr  # drift is an answer, not a failure
    printed = json.loads(result.stdout)
    assert printed.keys() == {
        "drift_detected",
        "simulated",
        "source",
        "incidents",
        "mix",
        "words",
        "limits",
    }
    assert (printed["simulated"], printed["incidents"]) == ("shifted", 50)
    assert printed["limits"].keys() == {"mix", "words"}


def test_too_few_incidents_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(drift, "_recent", lambda: ["kind: model_error\nerror: x"] * 49)

    result = CliRunner().invoke(app, ["drift", "check", "--json"])

    assert result.exit_code == 1
    assert result.stdout == ""
    [line] = result.stderr.splitlines()
    assert "49" in line and "50" in line


@pytest.mark.parametrize(
    ("texts", "distance"),
    [(["a b"], 0), (["c"], 1), (["a c"], 0.5)],
    ids=["same", "nothing-shared", "half"],
)
def test_distance_is_the_share_that_differs(texts: list[str], distance: float) -> None:
    assert drift.distances(texts, ["a b", "b a"])["words"] == pytest.approx(distance)
