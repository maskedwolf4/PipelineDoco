"""Decides whether a run is healthy."""

from pipelinedoco.core.contracts import Incident, RunOutput, SchemaSnapshot


def detect(out: RunOutput, baseline: list[SchemaSnapshot] | None) -> Incident | None:
    if out.failures:
        raise NotImplementedError("Incidents are not built yet")
    return None
