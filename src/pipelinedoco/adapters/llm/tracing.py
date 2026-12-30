"""Sends steps to Langfuse. Does nothing unless both of its keys are set."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID

from pipelinedoco.core.policies.text import mask


def _enabled() -> bool:
    return bool(os.environ.get("LANGFUSE_PUBLIC_KEY") and os.environ.get("LANGFUSE_SECRET_KEY"))


def trace_id(incident_id: str | None) -> str | None:
    """The incident's trace, or None without an incident or when tracing is off."""
    return UUID(incident_id).hex if incident_id and _enabled() else None


@contextmanager
def span(
    name: str, incident_id: str | None, as_type: str = "span", input: object = None
) -> Iterator[None]:
    """Record the body as one step of the incident's trace."""
    trace = trace_id(incident_id)
    if trace is None:
        yield
        return
    from langfuse import get_client  # slow to import, and not needed without keys

    failure = None
    with get_client().start_as_current_observation(  # type: ignore[call-overload]  # its overloads want a literal as_type
        name=name,
        as_type=as_type,
        trace_context={"trace_id": trace},
        input=None if input is None else mask(str(input)),
    ) as step:
        try:
            yield
        except Exception as exc:
            # Raised again below: Langfuse would store the text of an error that passes it unmasked.
            failure = exc
            step.update(level="ERROR", status_message=mask(str(exc)))
    if failure:
        raise failure


def flush() -> None:
    """Send what is still waiting. Call it before the process ends."""
    if _enabled():
        from langfuse import get_client

        get_client().flush()
