"""Decides what to do with an incident: retry, fix or escalate."""

import os
from functools import cache
from statistics import fmean
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from pipelinedoco.adapters import mlflow as registry
from pipelinedoco.adapters import warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import TriageAction
from pipelinedoco.triage import models
from pipelinedoco.triage.models import hard_rule as hard_rule

LLM = "prompted_llm"


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: TriageAction
    confidence: float | None  # None: no model was asked
    source: Literal["rule", "tfidf_logreg", "finetuned", "prompted_llm", "default"]
    version: str | None  # of the registered champion, if that one answered
    reason: str


def min_confidence() -> float:
    """Below this the champion is unsure. Raises ValueError when the setting is wrong."""
    value = os.environ.get("TRIAGE_MIN_CONFIDENCE") or "0.6"
    try:
        limit = float(value)
    except ValueError:
        limit = -1
    if not 0 <= limit <= 1:  # also false for nan
        raise ValueError(f"TRIAGE_MIN_CONFIDENCE must be from 0 to 1, not {value}")
    return limit


def _is_empty() -> bool:
    """No registry was ever made. Looking inside would make one, which takes seconds."""
    return not (
        os.environ.get("MLFLOW_TRACKING_URI") or (warehouse.REPO / "mlruns/mlflow.db").exists()
    )


def show(alias: str = registry.CHAMPION) -> registry.Registered:
    """The registered version with this alias. Raises ValueError when there is none."""
    found = None
    if not _is_empty():
        try:
            found = registry.find(models.tracking()[0], alias)
        except Exception as exc:  # MLflow passes on the errors of every library below it
            raise ValueError(f"The model registry cannot be read: {exc}") from exc
    if found is None:
        raise ValueError(f"No model is registered as {alias}, run `doco model register`")
    return found


@cache
def _champion(uri: str | None) -> tuple[registry.Registered, bytes]:
    """The champion and its file. A process keeps what it loaded, but never a failure."""
    found = show()
    is_llm = found.kind == LLM  # its file is the prompt, which is in our code too
    return found, b"" if is_llm else registry.artifact(models.tracking()[0], found.run_id)


def _loaded() -> tuple[registry.Registered, bytes]:
    return _champion(os.environ.get("MLFLOW_TRACKING_URI"))


def choose(text: str, incident_id: str) -> Decision:
    """The champion's answer. If it has none or is unsure the language model's, and then `fix`."""
    limit = min_confidence()
    version = None
    try:
        champion, artifact = _loaded()
        if champion.kind == LLM:
            version, reason = champion.version, "It is the champion"
        else:
            predict = models.predict_bert if champion.kind == "finetuned" else models.predict_tfidf
            [answer] = predict(artifact, [text])
            if answer.confidence >= limit:
                return Decision(
                    **answer.model_dump(),
                    source=champion.kind,
                    version=champion.version,
                    reason="It is the champion",
                )
            reason = f"The champion is unsure: {answer.action} with {answer.confidence:.2f}"
    except Exception as exc:  # whatever is wrong with a model, a healing goes on without it
        reason = f"The champion cannot be used: {exc}"
    try:
        [answer] = models.ask_llm([text], incident_id)
    except (client.InvalidReply, client.BudgetExceeded, client.LlmError) as exc:
        # The diagnosis can still turn it into `escalate`.
        return Decision(
            action="fix",
            confidence=None,
            source="default",
            version=None,
            reason=f"{reason}. The language model gave no answer: {exc}",
        )
    return Decision(**answer.model_dump(), source=LLM, version=version, reason=reason)


def settings() -> dict[str, str]:
    """What an eval has to note about triage. Raises ValueError when the registry is broken."""
    if _is_empty():
        return {}
    champion, _ = _loaded()
    return {
        "TRIAGE_CHAMPION": f"{champion.kind} {champion.version}",
        "TRIAGE_MIN_CONFIDENCE": str(min_confidence()),
    }


def register() -> registry.Registered:
    """Make the best scored model the champion. Provisional while the language model has no score.

    Raises ValueError when a local model has no score or the scores are not of the committed code.
    """
    from pipelinedoco.triage import evaluation

    report = evaluation.report()
    choice, rows = report["choice"], report["models"]
    local = {name: rows[name] for name in ("tfidf_logreg", "finetuned")}
    if provisional := choice is None:
        if problems := [p for p in report["problems"] if p != f"{LLM} is not measured"]:
            raise ValueError(f"No model can be registered: {'; '.join(problems)}")
        choice = evaluation.choose(local)
    compared: dict[str, Any] = local if provisional else {**local, LLM: rows[LLM]}
    means = ", ".join(
        f"{name} {fmean(row[split]['macro_f1'] for split in evaluation.UNSEEN):.2f}"
        for name, row in compared.items()
    )
    reason = (
        f"Mean macro-F1 on the two unseen sets: {means}. "
        f"Within {evaluation.TIE} the cheaper wins, then the faster"
    )
    if provisional:
        reason += f". {LLM} has no score yet"

    store, experiment = models.tracking()
    protocol, run_id = report["protocol"], rows[choice]["source"]
    if choice == LLM:  # its source is the name of the model
        run_id = registry.prompt_run(store, experiment, LLM, protocol, run_id, models.SYSTEM)
    tags = {
        "kind": choice,
        "protocol": protocol,
        "provisional": str(provisional).lower(),
        "reason": reason,
    }
    registry.register(store, run_id, tags)
    return show()
