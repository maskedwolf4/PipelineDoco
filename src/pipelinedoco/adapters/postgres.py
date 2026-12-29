"""The run store: runs, metrics, schemas, incidents and how they were healed."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import uuid4

import psycopg
from psycopg.rows import class_row, dict_row
from psycopg.types.json import Jsonb

from pipelinedoco.core.contracts import (
    Diagnosis,
    HealResult,
    Incident,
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
"""

INCIDENT_STATUS = {
    Outcome.PR_OPENED: "fix_proposed",
    Outcome.RETRIED_OK: "resolved",
    Outcome.NO_ACTION: "resolved",
    Outcome.ESCALATED: "escalated",
}


def connect() -> psycopg.Connection:
    """A new connection, with the tables in place. Use it in a `with` block, which closes it."""
    url = os.environ.get("POSTGRES_URL")
    if not url:
        raise psycopg.OperationalError("POSTGRES_URL is not set, see .env.example")
    con = psycopg.connect(url, connect_timeout=5)
    con.execute(TABLES)
    con.commit()
    return con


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
    """The newest incident as stored, or None when there is none yet."""
    with connect() as con, con.cursor(row_factory=dict_row) as cur:
        return cur.execute("select * from incidents order by created_at desc limit 1").fetchone()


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


@contextmanager
def heal_lock(incident_id: str) -> Iterator[None]:
    """Wait until no other process heals this incident, then keep it that way."""
    with connect() as con:
        con.autocommit = True  # an open transaction would hold back vacuum for the whole healing
        con.execute("select pg_advisory_lock(hashtextextended(%s, 0))", [incident_id])
        try:
            yield
        finally:
            con.execute("select pg_advisory_unlock(hashtextextended(%s, 0))", [incident_id])
