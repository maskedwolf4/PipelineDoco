"""Runs the jobs of the demo. Postgres holds the truth, a message is only a bell with a job ID."""

import logging
import os
import shutil
import time
import traceback
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg
from celery import Celery, Task, bootsteps
from celery.signals import worker_process_init
from kombu.exceptions import OperationalError as QueueError

from pipelinedoco import agent, pipeline, triage
from pipelinedoco.adapters import git, postgres, qdrant, warehouse
from pipelinedoco.adapters.llm import client
from pipelinedoco.core.contracts import RunStatus
from pipelinedoco.core.policies.text import mask
from pipelinedoco.faults import FAULTS

MAX_TRIES = 3
KEEP_SECONDS = 24 * 3600
FAILED = "Something went wrong on our side, please try again"
GAVE_UP = f"The job stopped {MAX_TRIES} times without an answer"
NO_FOLDER = "The data of this incident is gone. Break the pipeline again"
NO_INCIDENT = "This change did not break anything. Break the pipeline again"

logger = logging.getLogger(__name__)


def redis_url() -> str:
    return os.environ.get("REDIS_URL") or "redis://localhost:6379/0"


celery = Celery("doco", broker=redis_url())
celery.conf.update(
    task_default_queue="doco",
    task_serializer="json",
    accept_content=["json"],
    task_ignore_result=True,
    # A message goes away only after its job, so a killed worker loses nothing.
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    # One job in a process at a time, because a job changes the environment of its process.
    worker_pool="prefork",
    worker_concurrency=1,
    worker_enable_remote_control=False,
    worker_proc_alive_timeout=120,  # loading the models takes longer than the usual 4 seconds
    task_soft_time_limit=540,
    task_time_limit=600,
    broker_connection_retry_on_startup=True,
    broker_connection_max_retries=None,
    broker_transport_options={"visibility_timeout": 3600, "socket_connect_timeout": 5},
)


class _Ring(bootsteps.StartStopStep):  # type: ignore[misc]  # Celery has no types
    """Send every unfinished job again at each connection to Redis, which may have lost them."""

    requires = ("celery.worker.consumer.tasks:Tasks",)

    def start(self, parent: Any) -> None:
        try:
            for job_id in postgres.unfinished_jobs():
                send(job_id)
        except (psycopg.Error, QueueError) as exc:
            logger.error("The unfinished jobs were not sent again: %s", mask(str(exc)))


celery.steps["consumer"].add(_Ring)


@worker_process_init.connect  # type: ignore[untyped-decorator]
def _load_models(**_: object) -> None:
    """In the child and not before the fork, because the threads of a model do not survive one."""
    for load in (lambda: qdrant.embed(["warm up"], query=True), triage.settings):
        try:
            load()
        except Exception as exc:  # a healing goes on without them
            logger.warning("A model is not loaded: %s", mask(str(exc)))


def _demo_folder() -> Path:
    return warehouse.doco_home().absolute() / "demo"


@contextmanager
def _environment(**values: str) -> Iterator[None]:
    before = {name: os.environ.get(name) for name in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for name, value in before.items():
            if value is None:
                del os.environ[name]
            else:
                os.environ[name] = value


def _new_folder(name: str) -> Path:
    """An empty folder with a link to the clean files, which nothing changes."""
    folder = _demo_folder() / name
    if folder.exists():
        shutil.rmtree(folder)
    folder.mkdir(parents=True)
    (folder / "clean").symlink_to(warehouse.doco_home().absolute() / "clean")
    return folder


def prepare() -> None:
    """Build the clean warehouse that every break starts from."""
    warehouse.prepare_clean()
    home = _new_folder("template")
    with _environment(DOCO_HOME=str(home)):
        if pipeline.reset_all().status != RunStatus.HEALTHY:
            raise ValueError("The clean data did not give a healthy run")


def send(job_id: str) -> None:
    # No retry: the caller answers 503, and the worker finds the job at its next connection.
    run_job.apply_async((job_id,), retry=False)


class _Job(Task):  # type: ignore[misc]  # Celery has no types
    def on_failure(self, exc: Exception, task_id: str, args: Any, kwargs: Any, einfo: Any) -> None:
        """Only for the hard time limit, after which the job itself can store nothing."""
        postgres.finish_job(args[0], error=FAILED)


@celery.task(  # type: ignore[untyped-decorator]
    name="run_job",
    base=_Job,
    bind=True,
    # The database may come back. A job that reached it has a limited number of tries.
    autoretry_for=(psycopg.OperationalError,),
    retry_kwargs={"max_retries": None, "countdown": 10},
)
def run_job(self: Any, job_id: str) -> None:
    with postgres.try_lock(job_id) as mine:
        if not mine:
            # Another worker has it, or had it until a moment ago.
            raise self.retry(countdown=5, max_retries=None)
        row = postgres.start_job(job_id, os.getpid())
        if row is None:
            return
        if int(str(row["tries"])) > MAX_TRIES:
            postgres.finish_job(job_id, error=GAVE_UP)
            return
        try:
            _break(row) if row["kind"] == "break" else _heal(row)
        except psycopg.OperationalError:
            raise
        except Exception:
            logger.error("Job %s failed\n%s", job_id, mask(traceback.format_exc()))
            postgres.finish_job(job_id, error=FAILED)


def _delete_old_folders() -> None:
    for folder in _demo_folder().iterdir():
        if folder.name != "template" and time.time() - folder.stat().st_mtime > KEEP_SECONDS:
            shutil.rmtree(folder, ignore_errors=True)


def _break(row: dict[str, object]) -> None:
    job_id = str(row["id"])
    _delete_old_folders()
    # Before the environment changes, because both are found through DOCO_HOME.
    home, clean = _new_folder(job_id), _demo_folder() / "template/warehouse.duckdb"
    with _environment(DOCO_HOME=str(home)):
        pipeline.start_from(clean)
        FAULTS[str(row["fault"])].apply(int(str(row["seed"])))
        _, incident = pipeline.run_once()
    if incident is None:
        postgres.finish_job(job_id, error=NO_INCIDENT)
    else:
        # At once: until then the incident belongs to nobody.
        postgres.finish_job(job_id, incident_id=incident.id)


def _heal(row: dict[str, object]) -> None:
    job_id, incident_id = str(row["id"]), str(row["incident_id"])
    if row["mock"]:  # only planted by the smoke command, without data of its own
        home, mode = _demo_folder() / "template", "mock"
    else:
        home, mode = _home_of(incident_id), client.mode()
        # A stored result costs nothing, so it is shown even without money.
        if mode == "live" and not postgres.heal_result(incident_id) and _no_budget():
            postgres.finish_job(job_id, replay=True)
            return
    if not home.is_dir():
        postgres.finish_job(job_id, error=NO_FOLDER)
        return
    with _environment(DOCO_HOME=str(home), LLM_MODE=mode):
        try:
            # Always local: a visitor never reaches GitHub.
            agent.heal(incident_id, pr_mode="local")
        finally:
            git.delete_heal_branch(incident_id)
    postgres.finish_job(job_id)


def _home_of(incident_id: str) -> Path:
    """The folder of the break that caused the incident."""
    with postgres.connect() as con:
        [(job_id,)] = con.execute(
            "select id from jobs where kind = 'break' and incident_id = %s", [incident_id]
        ).fetchall()
    return _demo_folder() / str(job_id)


def _no_budget() -> bool:
    """Whether a repair at its highest price does not fit in what is left for today."""
    _, today = postgres.llm_spend(None)
    most = client._amount("MAX_COST_PER_INCIDENT_USD")
    return today + most > client._amount("DAILY_LLM_BUDGET_USD")
