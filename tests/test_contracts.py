import pytest
from pydantic import ValidationError

from pipelinedoco.core.contracts import FailureKind, Metric, Outcome


def test_unknown_fields_are_rejected() -> None:
    with pytest.raises(ValidationError):
        Metric.model_validate({"run_id": "r", "model": "m", "metric": "x", "value": 1, "oops": 1})


def test_failure_kinds_match_the_cli_contract() -> None:
    assert {k.value for k in FailureKind} == {
        "model_error",
        "test_failure",
        "source_missing",
        "infrastructure",
        "silent_drift",
    }


def test_outcomes_match_the_cli_contract() -> None:
    assert {o.value for o in Outcome} == {"pr_opened", "retried_ok", "escalated", "no_action"}
