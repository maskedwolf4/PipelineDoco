"""The run store: runs, metrics, schemas, incidents, how they were healed and the demo's jobs."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
from psycopg.rows import class_row, dict_row
from psycopg.types.json import Jsonb

from pipelinedoco.core.contracts import (
    Diagnosis,
    HealResult,
    Incident,
    IncidentRow,
    Job,
    JobKind,
    LlmUsage,
    Metric,
    Outcome,
    RunOutput,
    SchemaSnapshot,
    Target,
    ValidationResult,
)

TABLES = """
create table if not exists pipeline_runs (
  id text primary key, target text not null, started_at timestamptz not null,
  finished_at timestamptz not null, status text not null check (status in ('healthy','incident')),
  git_sha text not null);
create table if not exists run_metrics (
  run_id text not null references pipeline_runs(id), model text not null, metric text not null,
  value double precision not null, batch_date date);
create index if not exists run_metrics_run on run_metrics(run_id);
create table if not exists schema_snapshots (
  run_id text not null references pipeline_runs(id), relation text not null, columns jsonb not null,
  primary key (run_id, relation));
create table if not exists incidents (
  id text primary key, run_id text not null references pipeline_runs(id),
  failure_kind text not null, failed_node text not null, error_text text not null,
  schema_diff jsonb, status text not null, created_at timestamptz not null);
create table if not exists llm_calls (
  id text primary key, incident_id text references incidents(id), step text not null,
  provider text not null, model text not null, input_tokens int not null,
  output_tokens int not null, cost_usd double precision not null, latency_ms int not null,
  trace_id text, created_at timestamptz not null);
create index if not exists llm_calls_created on llm_calls(created_at);
create table if not exists heal_attempts (
  id text primary key, incident_id text not null references incidents(id),
  attempt_no int not null, diagnosis jsonb, patch text, validation jsonb not null,
  cost_usd double precision not null, trace_id text, created_at timestamptz not null,
  unique (incident_id, attempt_no));
create table if not exists heal_results (
  incident_id text primary key references incidents(id), outcome text not null,
  validation text not null, attempts int not null, cost_usd double precision not null,
  confidence double precision, pr_url text, pr_mode text not null, llm_mode text not null,
  finished_at timestamptz not null);
create table if not exists jobs (
  id text primary key, user_id text not null,
  kind text not null check (kind in ('break','heal')),
  fault text, seed int, incident_id text references incidents(id),
  mock boolean not null default false, replay boolean not null default false,
  state text not null check (state in ('queued','running','done','failed')),
  tries int not null default 0, worker_pid int, error text,
  created_at timestamptz not null, finished_at timestamptz);
create index if not exists jobs_user on jobs(user_id, created_at);
"""

INCIDENT_STATUS = {
    Outcome.PR_OPENED: "fix_proposed",
    Outcome.RETRIED_OK: "resolved",
    Outcome.NO_ACTION: "resolved",
    Outcome.ESCALATED: "escalated",
}

JOBS_PER_HOUR = 6  # for each user
MAX_UNFINISHED_JOBS = 100  # of all users together
JOB_COLUMNS = "id, kind, incident_id, state, replay, error"

_with_tables: set[str] = set()  # the URLs whose tables this process has created


class JobRefused(Exception):
    """This user, or everyone, has to wait. `retry_after` is in seconds."""

    def __init__(self, reason: str, retry_after: int) -> None:
        super().__init__(reason)
        self.reason = reason
        self.retry_after = retry_after


def connect() -> psycopg.Connection:
    """A new connection, with the tables in place. Use it in a `with` block, which closes it."""
    url = os.environ.get("POSTGRES_URL")
    if not url:
        raise psycopg.OperationalError("POSTGRES_URL is not set, see .env.example")
    con = psycopg.connect(url, connect_timeout=5)
    if url not in _with_tables:
        with con.transaction():
            # Two processes that create the same table at once would fail.
            _lock_transaction(con, "tables")
            con.execute(TABLES)
        _with_tables.add(url)
    return con


def _lock_transaction(con: psycopg.Connection, key: str) -> None:
    """Wait for this key, and keep it until the transaction ends."""
    con.execute("select pg_advisory_xact_lock(hashtextextended(%s, 0))", [key])


def last_healthy_snapshots(target: Target) -> list[SchemaSnapshot] | None:
    """The schemas of the newest healthy run, or None when there is no healthy run yet."""
    with connect() as con:
        rows = con.execute(
            """
            select run_id, relation, columns from schema_snapshots where run_id = (
              select id from pipeline_runs where target = %s and status = 'healthy'
              order by started_at desc limit 1)
            """,
            [target],
        ).fetchall()
    return [
        SchemaSnapshot(run_id=run_id, relation=relation, columns=columns)
        for run_id, relation, columns in rows
    ] or None


def save_run(out: RunOutput, incident: Incident | None) -> None:
    """Store a judged run and its incident, all or nothing."""
    with connect() as con, con.cursor() as cur:
        cur.execute(
            """
            insert into pipeline_runs (id, target, started_at, finished_at, status, git_sha)
            values (%(id)s, %(target)s, %(started_at)s, %(finished_at)s, %(status)s, %(git_sha)s)
            """,
            out.run.model_dump(),
        )
        cur.executemany(
            """
            insert into run_metrics (run_id, model, metric, value, batch_date)
            values (%(run_id)s, %(model)s, %(metric)s, %(value)s, %(batch_date)s)
            """,
            [metric.model_dump() for metric in out.metrics],
        )
        cur.executemany(
            "insert into schema_snapshots (run_id, relation, columns) values (%s, %s, %s)",
            [(s.run_id, s.relation, Jsonb(s.columns)) for s in out.snapshots],
        )
        if incident:
            _insert_incident(con, incident)


def save_incident(incident: Incident) -> None:
    with connect() as con:
        _insert_incident(con, incident)


def _insert_incident(con: psycopg.Connection, incident: Incident) -> None:
    row = incident.model_dump()
    if incident.schema_diff is not None:
        row["schema_diff"] = Jsonb(row["schema_diff"])
    con.execute(
        """
        insert into incidents (id, run_id, failure_kind, failed_node, error_text,
          schema_diff, status, created_at)
        values (%(id)s, %(run_id)s, %(failure_kind)s, %(failed_node)s, %(error_text)s,
          %(schema_diff)s, %(status)s, %(created_at)s)
        """,
        row,
    )


def latest_incident() -> dict[str, object] | None:
    """The newest incident as stored, or None. Those of the demo's visitors do not count."""
    with connect() as con, con.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            """
            select * from incidents where not exists (
              select 1 from jobs where jobs.incident_id = incidents.id)
            order by created_at desc limit 1
            """
        ).fetchone()


def incident(incident_id: str) -> dict[str, object] | None:
    """The incident as stored, or None when there is no such incident."""
    with connect() as con, con.cursor(row_factory=dict_row) as cur:
        return cur.execute("select * from incidents where id = %s", [incident_id]).fetchone()


def baseline_metrics(run_id: str) -> list[Metric]:
    """Metrics of the newest healthy run of the same target before this run."""
    with connect() as con, con.cursor(row_factory=class_row(Metric)) as cur:
        return cur.execute(
            """
            select run_id, model, metric, value, batch_date from run_metrics where run_id = (
              select older.id from pipeline_runs older
              join pipeline_runs this on this.id = %s and this.target = older.target
              where older.status = 'healthy' and older.started_at < this.started_at
              order by older.started_at desc limit 1)
            """,
            [run_id],
        ).fetchall()


def last_healthy_metrics(target: Target) -> list[Metric]:
    """Metrics of the newest healthy run, or [] when there is no healthy run yet."""
    with connect() as con, con.cursor(row_factory=class_row(Metric)) as cur:
        return cur.execute(
            """
            select run_id, model, metric, value, batch_date from run_metrics where run_id = (
              select id from pipeline_runs where target = %s and status = 'healthy'
              order by started_at desc limit 1)
            """,
            [target],
        ).fetchall()


def recent_metrics(run_id: str, runs: int = 5) -> list[dict[str, object]]:
    """Totals per run, model and metric for this run and the ones before it, newest first."""
    with connect() as con, con.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            """
            select m.run_id, m.model, m.metric, sum(m.value) as total
            from run_metrics m join (
              select older.id, older.started_at from pipeline_runs older
              join pipeline_runs this on this.id = %s and this.target = older.target
              where older.started_at <= this.started_at
              order by older.started_at desc limit %s) recent on recent.id = m.run_id
            group by m.run_id, m.model, m.metric, recent.started_at
            order by recent.started_at desc, m.model, m.metric
            """,
            [run_id, runs],
        ).fetchall()


def save_llm_call(
    *,
    incident_id: str | None,
    step: str,
    provider: str,
    model: str,
    input_tokens: int,
    output_tokens: int,
    cost_usd: float,
    latency_ms: int,
    trace_id: str | None,
) -> None:
    with connect() as con:
        con.execute(
            """
            insert into llm_calls (id, incident_id, step, provider, model, input_tokens,
              output_tokens, cost_usd, latency_ms, trace_id, created_at)
            values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                str(uuid4()),
                incident_id,
                step,
                provider,
                model,
                input_tokens,
                output_tokens,
                cost_usd,
                latency_ms,
                trace_id,
                datetime.now(UTC),
            ],
        )


def llm_spend(incident_id: str | None) -> tuple[float, float]:
    """USD spent on this incident, and on everything since 00:00 UTC today."""
    with connect() as con:
        [(on_incident, today)] = con.execute(
            """
            select coalesce(sum(cost_usd) filter (where incident_id = %s), 0),
              coalesce(sum(cost_usd) filter (
                where created_at >= date_trunc('day', now(), 'UTC')), 0)
            from llm_calls
            """,
            [incident_id],
        ).fetchall()
    return on_incident, today


def llm_usage(incident_id: str) -> LlmUsage:
    """Every model call for this incident together."""
    with connect() as con, con.cursor(row_factory=class_row(LlmUsage)) as cur:
        [usage] = cur.execute(
            """
            select count(*) as requests, coalesce(sum(input_tokens), 0) as input_tokens,
              coalesce(sum(output_tokens), 0) as output_tokens,
              coalesce(sum(cost_usd), 0) as cost_usd
            from llm_calls where incident_id = %s
            """,
            [incident_id],
        ).fetchall()
    return usage


def save_attempt(
    *,
    incident_id: str,
    attempt_no: int,
    diagnosis: Diagnosis | None,
    patch: str | None,
    validation: ValidationResult,
    cost_usd: float,
    trace_id: str | None,
) -> None:
    """Store an attempt. Saving it again replaces it, because a resumed run repeats its step."""
    with connect() as con:
        con.execute(
            """
            insert into heal_attempts (id, incident_id, attempt_no, diagnosis, patch, validation,
              cost_usd, trace_id, created_at)
            values (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            on conflict (incident_id, attempt_no) do update set
              diagnosis = excluded.diagnosis, patch = excluded.patch,
              validation = excluded.validation, cost_usd = excluded.cost_usd,
              trace_id = excluded.trace_id, created_at = excluded.created_at
            """,
            [
                str(uuid4()),
                incident_id,
                attempt_no,
                Jsonb(diagnosis.model_dump()) if diagnosis else None,
                patch,
                Jsonb(validation.model_dump()),
                cost_usd,
                trace_id,
                datetime.now(UTC),
            ],
        )


def attempts(incident_id: str) -> list[dict[str, object]]:
    with connect() as con, con.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            "select * from heal_attempts where incident_id = %s order by attempt_no", [incident_id]
        ).fetchall()


def save_heal_result(result: HealResult) -> None:
    """Store the result and the incident's new status, both or neither."""
    with connect() as con:
        con.execute(
            """
            insert into heal_results (incident_id, outcome, validation, attempts, cost_usd,
              confidence, pr_url, pr_mode, llm_mode, finished_at)
            values (%(incident_id)s, %(outcome)s, %(validation)s, %(attempts)s, %(cost_usd)s,
              %(confidence)s, %(pr_url)s, %(pr_mode)s, %(llm_mode)s, %(finished_at)s)
            """,
            result.model_dump() | {"finished_at": datetime.now(UTC)},
        )
        con.execute(
            "update incidents set status = %s where id = %s",
            [INCIDENT_STATUS[result.outcome], result.incident_id],
        )


def heal_result(incident_id: str) -> HealResult | None:
    with connect() as con, con.cursor(row_factory=class_row(HealResult)) as cur:
        return cur.execute(
            """
            select incident_id, outcome, validation, attempts, cost_usd, confidence, pr_url,
              pr_mode, llm_mode
            from heal_results where incident_id = %s
            """,
            [incident_id],
        ).fetchone()


def add_break_job(user: str, fault: str, seed: int) -> Job:
    """Queue a break of the demo pipeline. Raises JobRefused."""
    with connect() as con:
        _lock_transaction(con, f"jobs:{user}")
        _check_limits(con, user)
        return _insert_job(con, user, "break", fault=fault, seed=seed)


def add_heal_job(user: str, incident_id: str, *, mock: bool = False) -> Job | None:
    """Queue a healing, or return the one that exists. None when the incident is not the user's.

    `mock` is for the smoke command, never for a request. Raises JobRefused.
    """
    with connect() as con:
        _lock_transaction(con, f"jobs:{user}")
        if not _owned_incident(con, user, incident_id):
            return None
        with con.cursor(row_factory=class_row(Job)) as cur:
            existing = cur.execute(
                f"""
                select {JOB_COLUMNS} from jobs
                where kind = 'heal' and incident_id = %s and state <> 'failed' and not replay
                """,  # noqa: S608 - a constant
                [incident_id],
            ).fetchone()
        if existing:
            return existing
        _check_limits(con, user)
        return _insert_job(con, user, "heal", incident_id=incident_id, mock=mock)


def _check_limits(con: psycopg.Connection, user: str) -> None:
    now = datetime.now(UTC)
    # shortcut: the lock is per user, so requests at the same moment can pass the limit for all by
    # a few. Take one lock for everyone if that ever matters
    [(own, everyone)] = con.execute(
        """
        select count(*) filter (where user_id = %s), count(*) from jobs
        where state in ('queued', 'running')
        """,
        [user],
    ).fetchall()
    if own:
        raise JobRefused("Your last job is still running", 10)
    if everyone >= MAX_UNFINISHED_JOBS:
        raise JobRefused("Too many jobs are waiting", 60)
    recent = con.execute(
        "select created_at from jobs where user_id = %s and created_at > %s order by created_at",
        [user, now - timedelta(hours=1)],
    ).fetchall()
    if len(recent) >= JOBS_PER_HOUR:
        free_at = recent[-JOBS_PER_HOUR][0] + timedelta(hours=1)
        raise JobRefused(
            f"Only {JOBS_PER_HOUR} jobs an hour are allowed",
            int((free_at - now).total_seconds()) + 1,
        )


def _insert_job(
    con: psycopg.Connection,
    user: str,
    kind: JobKind,
    *,
    fault: str | None = None,
    seed: int | None = None,
    incident_id: str | None = None,
    mock: bool = False,
) -> Job:
    with con.cursor(row_factory=class_row(Job)) as cur:
        [job] = cur.execute(
            f"""
            insert into jobs (id, user_id, kind, fault, seed, incident_id, mock, state, created_at)
            values (%s, %s, %s, %s, %s, %s, %s, 'queued', %s) returning {JOB_COLUMNS}
            """,  # noqa: S608 - a constant
            [str(uuid4()), user, kind, fault, seed, incident_id, mock, datetime.now(UTC)],
        ).fetchall()
    return job


def start_job(job_id: str, pid: int) -> dict[str, object] | None:
    """Count one more try. Returns the whole row, or None when the job is finished or unknown."""
    with connect() as con, con.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            """
            update jobs set state = 'running', tries = tries + 1, worker_pid = %s
            where id = %s and state in ('queued', 'running') returning *
            """,
            [pid, job_id],
        ).fetchone()


def finish_job(
    job_id: str,
    *,
    incident_id: str | None = None,
    replay: bool = False,
    error: str | None = None,
) -> None:
    """End a job: failed with an error, done without. A finished job stays as it is."""
    with connect() as con:
        con.execute(
            """
            update jobs set state = %s, error = %s, replay = %s, finished_at = %s,
              incident_id = coalesce(%s, incident_id)
            where id = %s and state in ('queued', 'running')
            """,
            [
                "done" if error is None else "failed",
                error,
                replay,
                datetime.now(UTC),
                incident_id,
                job_id,
            ],
        )


def unfinished_jobs() -> list[str]:
    """The IDs of all users' unfinished jobs, oldest first."""
    with connect() as con:
        rows = con.execute(
            "select id from jobs where state in ('queued', 'running') order by created_at"
        ).fetchall()
    return [job_id for (job_id,) in rows]


def job(user: str, job_id: str) -> Job | None:
    """The user's job. None for an unknown one, and for one of somebody else."""
    with connect() as con, con.cursor(row_factory=class_row(Job)) as cur:
        return cur.execute(
            f"select {JOB_COLUMNS} from jobs where id = %s and user_id = %s",  # noqa: S608 - a constant
            [job_id, user],
        ).fetchone()


def heal_job(user: str, incident_id: str) -> Job | None:
    """The user's newest repair of this incident, or None when there was none."""
    with connect() as con, con.cursor(row_factory=class_row(Job)) as cur:
        return cur.execute(
            f"""
            select {JOB_COLUMNS} from jobs
            where kind = 'heal' and incident_id = %s and user_id = %s
            order by created_at desc limit 1
            """,  # noqa: S608 - a constant
            [incident_id, user],
        ).fetchone()


def user_incidents(user: str) -> list[IncidentRow]:
    """The incidents that the user's own breaks caused, newest first."""
    with connect() as con, con.cursor(row_factory=class_row(IncidentRow)) as cur:
        return cur.execute(
            """
            select i.id, i.failure_kind, i.failed_node, i.status, i.created_at, r.outcome
            from jobs j join incidents i on i.id = j.incident_id
            left join heal_results r on r.incident_id = i.id
            where j.user_id = %s and j.kind = 'break' order by i.created_at desc
            """,
            [user],
        ).fetchall()


def user_incident(user: str, incident_id: str) -> dict[str, object] | None:
    """The user's incident as stored. None for an unknown one, and for one of somebody else."""
    with connect() as con:
        return _owned_incident(con, user, incident_id)


def _owned_incident(
    con: psycopg.Connection, user: str, incident_id: str
) -> dict[str, object] | None:
    with con.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            """
            select i.* from incidents i join jobs j on j.incident_id = i.id
            where i.id = %s and j.user_id = %s and j.kind = 'break'
            """,
            [incident_id, user],
        ).fetchone()


@contextmanager
def lock(key: str) -> Iterator[None]:
    """Wait until no other process holds this key, then hold it. A killed process frees it."""
    with connect() as con:
        con.autocommit = True  # an open transaction would hold back vacuum for all that time
        con.execute("select pg_advisory_lock(hashtextextended(%s, 0))", [key])
        try:
            yield
        finally:
            _unlock(con, key)


@contextmanager
def try_lock(key: str) -> Iterator[bool]:
    """Like `lock`, but it does not wait: False when another process holds the key."""
    with connect() as con:
        con.autocommit = True
        [(held,)] = con.execute(
            "select pg_try_advisory_lock(hashtextextended(%s, 0))", [key]
        ).fetchall()
        try:
            yield held
        finally:
            if held:
                _unlock(con, key)


def _unlock(con: psycopg.Connection, key: str) -> None:
    con.execute("select pg_advisory_unlock(hashtextextended(%s, 0))", [key])
