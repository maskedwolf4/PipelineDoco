"""The run store: runs, metrics, schemas and incidents."""

import os

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from pipelinedoco.core.contracts import Incident, RunOutput, SchemaSnapshot, Target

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
"""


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
            row = incident.model_dump()
            if incident.schema_diff is not None:
                row["schema_diff"] = Jsonb(row["schema_diff"])
            cur.execute(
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
