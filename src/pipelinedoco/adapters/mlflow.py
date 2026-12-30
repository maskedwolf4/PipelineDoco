"""The model registry: one registered model, whose alias says which version is in use."""

import os
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, NamedTuple

NAME = "triage"
CHAMPION = "champion"
# Nothing listens there. Without retries, or MLflow would go on trying for minutes.
OUTAGE = {"MLFLOW_TRACKING_URI": "http://127.0.0.1:9", "MLFLOW_HTTP_REQUEST_MAX_RETRIES": "0"}


class Registered(NamedTuple):
    name: str
    version: str
    kind: str
    provisional: bool
    reason: str
    run_id: str


def find(store: Any, alias: str) -> Registered | None:
    """The version that has this alias, or None when nothing is registered under it."""
    from mlflow.exceptions import MlflowException

    try:
        found = store.get_model_version_by_alias(NAME, alias)
    except MlflowException as exc:
        # A missing alias is reported as an invalid parameter, a missing model as not found.
        if exc.error_code in ("RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE"):
            return None
        raise
    tags = found.tags
    return Registered(
        name=found.name,
        version=str(found.version),
        kind=tags["kind"],
        provisional=tags["provisional"] == "true",
        reason=tags["reason"],
        run_id=found.run_id,
    )


def register(store: Any, run_id: str, tags: dict[str, str]) -> None:
    """Make the model of this run the champion. A run that is registered gets no second version."""
    if not store.search_registered_models(f"name = '{NAME}'"):
        store.create_registered_model(NAME)
    versions = store.search_model_versions(f"name = '{NAME}'")
    version = next((found.version for found in versions if found.run_id == run_id), None)
    if version is None:
        source = store.get_run(run_id).info.artifact_uri
        version = store.create_model_version(NAME, source, run_id, tags=tags).version
    for key, value in tags.items():
        store.set_model_version_tag(NAME, str(version), key, value)
    # Last, so that the agent never sees a version without its tags.
    store.set_registered_model_alias(NAME, CHAMPION, str(version))


def prompt_run(store: Any, experiment: str, kind: str, protocol: str, model: str, text: str) -> str:
    """The run that keeps a prompt and the name of its model. The same prompt is kept once."""
    tags = {"kind": kind, "protocol": protocol, "model": model}
    wanted = " and ".join(f"tags.{key} = '{value}'" for key, value in tags.items())
    if runs := store.search_runs([experiment], f"{wanted} and status = 'FINISHED'", max_results=1):
        return str(runs[0].info.run_id)
    run_id = str(store.create_run(experiment, tags=tags).info.run_id)
    store.log_param(run_id, "model", model)
    store.log_text(run_id, text, "prompt.txt")
    store.set_terminated(run_id)
    return run_id


def artifact(store: Any, run_id: str) -> bytes:
    with tempfile.TemporaryDirectory() as folder:
        return Path(store.download_artifacts(run_id, "model.bin", folder)).read_bytes()


@contextmanager
def outage() -> Iterator[None]:
    """A real one: the normal code finds nobody at the registry's address."""
    # shortcut: this holds for the whole process, so give it to the client if threads ever heal
    before = {name: os.environ.get(name) for name in OUTAGE}
    os.environ.update(OUTAGE)
    try:
        yield
    finally:
        for name, value in before.items():
            if value is None:
                del os.environ[name]
            else:
                os.environ[name] = value
