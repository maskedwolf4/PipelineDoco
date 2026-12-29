"""Loading the landing files, restoring them, and measuring the result."""

from __future__ import annotations

import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any, NoReturn

import duckdb
import pytest
from conftest import FAKE_SECRET, CleanBuild

from pipelinedoco import pipeline
from pipelinedoco.adapters import dbt, postgres, warehouse
from pipelinedoco.core.contracts import Incident, NodeResult, RunOutput, RunStatus

DAILY_TOTALS = (
    "trip_count",
    "card_trip_count",
    "fare_total",
    "tip_total",
    "tolls_total",
    "revenue_total",
    "distance_total",
)

MODELS = (
    "stg_trips",
    "stg_zones",
    "int_trips_enriched",
    "dim_zones",
    "fct_daily_revenue",
    "fct_zone_demand",
)
STG_TRIPS_COLUMNS = (
    "trip_id",
    "pickup_at",
    "dropoff_at",
    "pickup_date",
    "pickup_hour",
    "pickup_zone_id",
    "dropoff_zone_id",
    "payment_type",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "tolls_amount",
    "total_amount",
)

# Ends when stdin closes. The alarm ends it, and the read below, if the test never gets that far.
HOLD_LOCK = """
import signal, sys, duckdb
signal.alarm(30)
con = duckdb.connect(sys.argv[1])
print("locked", flush=True)
sys.stdin.read()
"""


def rows(db_path: Path, sql: str) -> list[tuple[Any, ...]]:
    with duckdb.connect(str(db_path), read_only=True) as con:
        return con.execute(sql).fetchall()


def all_metrics(db_path: Path) -> dict[tuple[str, str, date | None], float]:
    return {
        (m.model, m.metric, m.batch_date): m.value
        for m in warehouse.collect_metrics(db_path, "run-1")
    }


def mart_metrics(db_path: Path) -> dict[tuple[str, str, date | None], float]:
    return {
        key: value
        for key, value in all_metrics(db_path).items()
        if key[0].startswith(("fct_", "dim_"))
    }


def files(folder: Path) -> dict[str, bytes]:
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def test_load_adds_batch_date_and_all_rows(doco_home: Path) -> None:
    db_path = doco_home / "warehouse.duckdb"

    assert warehouse.load_landing(db_path) == []

    assert len(warehouse.BATCH_DAYS) == 31
    assert rows(
        db_path,
        """
        select count(*), count(distinct _batch_date),
               count(*) filter (_batch_date::date = tpep_pickup_datetime::date)
        from raw.trips
        """,
    ) == [(744, 31, 744)]
    assert rows(db_path, "select count(*) from raw.zones") == [(5,)]
    assert "filename" not in {name for name, *_ in rows(db_path, "describe raw.trips")}


def test_missing_daily_file_is_a_load_failure(doco_home: Path) -> None:
    db_path = doco_home / "warehouse.duckdb"
    assert warehouse.load_landing(db_path) == []
    (doco_home / "landing/trips/2024-01-17.parquet").unlink()

    [failure] = warehouse.load_landing(db_path)

    assert (failure.node, failure.kind) == ("raw.trips", "load")
    assert "2024-01-17.parquet" in failure.message
    assert rows(db_path, "select count(*) from raw.trips") == [(744,)]


@pytest.mark.parametrize("relation", warehouse.RELATIONS)
@pytest.mark.parametrize("corrupt", [False, True], ids=["missing", "corrupt"])
def test_unreadable_file_is_reported_on_its_relation(
    doco_home: Path, relation: str, corrupt: bool
) -> None:
    db_path = doco_home / "warehouse.duckdb"
    assert warehouse.load_landing(db_path) == []
    file = min((doco_home / "landing" / relation).iterdir())
    if corrupt:
        file.write_bytes(b"not parquet")
    else:
        file.unlink()

    [failure] = warehouse.load_landing(db_path)

    assert (failure.node, failure.kind) == (f"raw.{relation}", "load")
    assert rows(
        db_path, "select (select count(*) from raw.trips), (select count(*) from raw.zones)"
    ) == [(744, 5)]


def test_failed_load_rolls_back(doco_home: Path) -> None:
    db_path = doco_home / "warehouse.duckdb"
    assert warehouse.load_landing(db_path) == []
    tables = [f"from raw.{name} order by all" for name in warehouse.RELATIONS]
    before = [rows(db_path, sql) for sql in tables]
    # Trips load first, so without a rollback the changed day would stay behind.
    trips = doco_home / "landing/trips"
    shutil.copy(trips / "2024-01-02.parquet", trips / "2024-01-01.parquet")
    (doco_home / "landing/zones/zones.parquet").write_bytes(b"not parquet")

    [failure] = warehouse.load_landing(db_path)

    assert (failure.node, failure.kind) == ("raw.zones", "load")
    assert [rows(db_path, sql) for sql in tables] == before


def test_locked_warehouse_is_reported_not_raised(doco_home: Path) -> None:
    db_path = doco_home / "warehouse.duckdb"
    holder = subprocess.Popen(
        [sys.executable, "-c", HOLD_LOCK, str(db_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None
        assert holder.stdout.readline() == "locked\n"
        [failure] = warehouse.load_landing(db_path)
    finally:
        holder.communicate(timeout=10)

    assert (failure.node, failure.kind) == ("warehouse", "load")
    assert "could not set lock" in failure.message.lower()


def test_landing_schemas_do_not_need_the_warehouse(doco_home: Path) -> None:
    snapshots = warehouse.landing_schemas("run-1")

    assert {s.run_id for s in snapshots} == {"run-1"}
    columns = {s.relation: s.columns for s in snapshots}
    assert columns.keys() == {"raw.trips", "raw.zones"}
    with duckdb.connect() as con:
        described = con.execute(f"describe from '{doco_home}/clean/trips/2024-01-01.parquet'")
        assert columns["raw.trips"] == {name: kind for name, kind, *_ in described.fetchall()}
    assert columns["raw.zones"].keys() == {"LocationID", "Borough", "Zone", "service_zone"}
    assert not (doco_home / "warehouse.duckdb").exists()


def test_restore_landing_undoes_changes(doco_home: Path) -> None:
    before = files(doco_home / "clean")
    trips = doco_home / "landing/trips"
    (trips / "2024-01-01.parquet").write_bytes(b"edited")
    (trips / "2024-01-02.parquet").unlink()
    (trips / "2024-02-01.parquet").write_bytes(b"extra")

    warehouse.restore_landing()

    assert files(doco_home / "landing") == before
    assert files(doco_home / "clean") == before


def test_restore_landing_without_clean_keeps_landing(doco_home: Path) -> None:
    shutil.rmtree(doco_home / "clean")
    before = files(doco_home / "landing")

    with pytest.raises(FileNotFoundError, match="run `doco reset` first"):
        warehouse.restore_landing()

    assert files(doco_home / "landing") == before


def test_prepare_clean_skips_network_when_cached(
    doco_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_network(*args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("prepare_clean used the network")

    monkeypatch.setattr("urllib.request.urlopen", no_network)
    before = files(doco_home / "clean")

    warehouse.prepare_clean()

    assert files(doco_home / "clean") == before


@pytest.mark.parametrize(
    "change",
    [
        "alter table raw.trips rename fare_amount to fare_amt",
        "alter table raw.trips alter fare_amount type varchar using '$' || fare_amount",
    ],
    ids=["renamed", "text"],
)
def test_metrics_skip_raw_fare_when_column_is_gone(
    clean_build: CleanBuild, tmp_path: Path, change: str
) -> None:
    db_path = tmp_path / clean_build.db_path.name
    shutil.copy(clean_build.db_path, db_path)
    raw_fare = ("raw.trips", "fare_total")
    healthy = {(m.model, m.metric) for m in warehouse.collect_metrics(db_path, "run-1")}
    assert healthy == {
        ("raw.trips", "trip_count"),
        raw_fare,
        *(("fct_daily_revenue", column) for column in DAILY_TOTALS),
        ("fct_zone_demand", "checksum"),
        ("dim_zones", "checksum"),
        *((model, "row_count") for model in ("fct_daily_revenue", "fct_zone_demand", "dim_zones")),
        *((model, "date_sum") for model in ("fct_daily_revenue", "fct_zone_demand")),
        *((model, "column_count") for model in MODELS),
        ("stg_trips", "checksum"),
        ("stg_trips", "median_fare"),
        *(("stg_trips", f"hour_share_{hour:02}") for hour in range(24)),
        ("stg_zones", "row_count"),
        ("stg_zones", "distinct_zone_id"),
    }

    with duckdb.connect(str(db_path)) as con:
        con.execute(change)
    metrics = warehouse.collect_metrics(db_path, "run-1")

    assert {(m.model, m.metric) for m in metrics} == healthy - {raw_fare}
    raw_counts = [m for m in metrics if (m.model, m.metric) == ("raw.trips", "trip_count")]
    assert {m.batch_date: m.value for m in raw_counts} == dict.fromkeys(warehouse.BATCH_DAYS, 24)


def test_metrics_count_zone_rows_and_keys(clean_build: CleanBuild, tmp_path: Path) -> None:
    """Two rows for one zone explain why the join counts its trips twice."""
    db_path = Path(shutil.copy(clean_build.db_path, tmp_path))

    def zones() -> dict[tuple[str, date | None], float]:
        return {
            (m.metric, m.batch_date): m.value
            for m in warehouse.collect_metrics(db_path, "run-1")
            if m.model == "stg_zones"
        }

    columns = {("column_count", None): 4}
    assert zones() == columns | {("row_count", None): 5, ("distinct_zone_id", None): 5}

    with duckdb.connect(str(db_path)) as con:
        con.execute("insert into main.stg_zones from main.stg_zones where zone_id in ('4', '132')")

    assert zones() == columns | {("row_count", None): 7, ("distinct_zone_id", None): 5}


def test_run_compares_its_numbers_with_the_last_healthy_run(
    doco_home: Path, clean_build: CleanBuild, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run with a silent fault is stored as an incident, so it is never the next baseline."""
    saved: list[tuple[RunOutput, Incident | None]] = []
    history = warehouse.collect_metrics(clean_build.db_path, "last-healthy-run")

    def build(project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
        shutil.copy(clean_build.db_path, db_path)
        with duckdb.connect(str(db_path)) as con:
            con.execute(
                "update main.stg_trips set fare_amount = fare_amount * 100 "
                "where pickup_date = '2024-01-31'"
            )
        return []

    monkeypatch.setattr(dbt, "build", build)
    monkeypatch.setattr(postgres, "last_healthy_snapshots", lambda target: None)
    monkeypatch.setattr(postgres, "last_healthy_metrics", lambda target: history)
    monkeypatch.setattr(postgres, "save_run", lambda out, incident: saved.append((out, incident)))

    run, incident = pipeline.run_once()

    assert incident is not None
    assert (incident.failure_kind, incident.failed_node) == ("silent_drift", "raw.trips")
    assert run.status == RunStatus.INCIDENT
    [(out, saved_incident)] = saved
    assert (out.run, saved_incident) == (run, incident)
    assert out.metrics, "without its numbers nobody can see what changed"


def test_metrics_see_every_mart_column(clean_build: CleanBuild, tmp_path: Path) -> None:
    """A fix that fills any mart column with wrong values has to change a number."""
    db_path = tmp_path / clean_build.db_path.name
    shutil.copy(clean_build.db_path, db_path)
    columns = rows(
        db_path,
        """
        select table_name, column_name, data_type from information_schema.columns
        where table_schema = 'main' and (table_name like 'fct_%' or table_name like 'dim_%')
        """,
    )
    assert {table for table, *_ in columns} == {"fct_daily_revenue", "fct_zone_demand", "dim_zones"}
    before = mart_metrics(db_path)
    days = {
        model: {day for name, _, day in before if name == model}
        for model in ("fct_daily_revenue", "fct_zone_demand", "dim_zones")
    }
    every_day = set(warehouse.BATCH_DAYS)
    assert days == {
        "fct_daily_revenue": every_day | {None},
        "fct_zone_demand": every_day | {None},
        "dim_zones": {None},
    }

    for table, column, kind in columns:
        other = f"{column} || '?'" if kind == "VARCHAR" else f"{column} + 1"
        with duckdb.connect(str(db_path)) as con:
            con.execute(
                f"update main.{table} set {column} = {other} "
                f"where rowid = (select max(rowid) from main.{table})"
            )
        after = mart_metrics(db_path)
        changed = {key[:2] for key, _ in before.items() ^ after.items()}
        before = after

        if column == "trip_date":
            assert (table, "date_sum") in changed
            changed.remove((table, "date_sum"))
        if table != "fct_daily_revenue":
            assert changed == {(table, "checksum")}, column
        elif column in DAILY_TOTALS:
            assert changed == {(table, column)}
        else:
            assert changed == {(table, total) for total in DAILY_TOTALS}, column


def test_metrics_see_swapped_zones(clean_build: CleanBuild, tmp_path: Path) -> None:
    """The model reads the dropoff zone as the pickup zone: every daily total stays the same."""
    db_path = tmp_path / clean_build.db_path.name
    shutil.copy(clean_build.db_path, db_path)
    before = mart_metrics(db_path)

    with duckdb.connect(str(db_path)) as con:
        con.execute(
            """
            create or replace table main.fct_zone_demand as
            select t.pickup_date as trip_date, z.zone_id, z.borough, z.zone_name,
                   count(*) as trip_count, sum(t.fare_amount) as fare_total
            from main.stg_trips t join main.stg_zones z on z.zone_id = t.dropoff_zone_id
            group by all
            """
        )
    after = mart_metrics(db_path)

    changed = {key[:2] for key, _ in before.items() ^ after.items()}
    assert ("fct_zone_demand", "checksum") in changed
    assert {model for model, _ in changed} == {"fct_zone_demand"}


def change_types_and_order(db_path: Path) -> None:
    with duckdb.connect(str(db_path)) as con:
        con.execute("alter table main.fct_daily_revenue alter trip_date type timestamp")
        con.execute(
            """
            create or replace table main.fct_zone_demand as
            select fare_total::double as fare_total, trip_count::integer as trip_count,
                   zone_name, borough, zone_id, trip_date::timestamp as trip_date
            from main.fct_zone_demand order by fare_total
            """
        )
        con.execute(
            """
            create or replace table main.dim_zones as
            select service_zone, zone_name, borough, zone_id from main.dim_zones order by zone_name
            """
        )
        con.execute(
            """
            create or replace table main.stg_trips as
            select total_amount::double as total_amount, tolls_amount::double as tolls_amount,
                   tip_amount::double as tip_amount, fare_amount::decimal(18, 2) as fare_amount,
                   trip_distance::double as trip_distance, payment_type::bigint as payment_type,
                   dropoff_zone_id::integer as dropoff_zone_id,
                   pickup_zone_id::integer as pickup_zone_id, pickup_hour::bigint as pickup_hour,
                   pickup_date::timestamp as pickup_date, dropoff_at::timestamp_ns as dropoff_at,
                   pickup_at::timestamp_ns as pickup_at, trip_id
            from main.stg_trips order by fare_amount
            """
        )


def test_checksum_ignores_types_and_order(clean_build: CleanBuild, tmp_path: Path) -> None:
    """A correct fix may change a column's type or place, and must not fail for it."""
    db_path = tmp_path / clean_build.db_path.name
    shutil.copy(clean_build.db_path, db_path)
    before = all_metrics(db_path)
    assert ("dim_zones", "checksum", None) in before
    assert {day for model, name, day in before if (model, name) == ("stg_trips", "checksum")} == {
        *warehouse.BATCH_DAYS
    }

    change_types_and_order(db_path)

    assert all_metrics(db_path) == before


@pytest.mark.parametrize("damage", ["changed", "null"])
@pytest.mark.parametrize("column", STG_TRIPS_COLUMNS)
def test_metrics_see_every_trip_column(
    clean_build: CleanBuild, tmp_path: Path, column: str, damage: str
) -> None:
    """No mart uses dropoff_zone_id or dropoff_at, so only this checksum shows them."""
    db_path = Path(shutil.copy(clean_build.db_path, tmp_path))
    kinds = {name: kind for name, kind, *_ in rows(db_path, "describe main.stg_trips")}
    assert tuple(kinds) == STG_TRIPS_COLUMNS, "a new column has to be in the checksum too"
    before = all_metrics(db_path)
    one = {"VARCHAR": "|| '?'", "TIMESTAMP": "+ interval 1 second"}.get(kinds[column], "+ 1")
    value = "null" if damage == "null" else f"{column} {one}"

    with duckdb.connect(str(db_path)) as con:
        con.execute(
            f"update main.stg_trips set {column} = {value} "
            "where rowid = (select max(rowid) from main.stg_trips)"
        )

    changed = {key[:2] for key, _ in before.items() ^ all_metrics(db_path).items()}
    assert ("stg_trips", "checksum") in changed


@pytest.mark.parametrize("model", MODELS)
def test_metrics_see_an_extra_column(clean_build: CleanBuild, tmp_path: Path, model: str) -> None:
    db_path = Path(shutil.copy(clean_build.db_path, tmp_path))
    before = all_metrics(db_path)

    with duckdb.connect(str(db_path)) as con:
        con.execute(f"alter table main.{model} add column extra integer")

    after = all_metrics(db_path)
    key = (model, "column_count", None)
    assert {name for name, _ in before.items() ^ after.items()} == {key}
    assert after[key] == before[key] + 1


NULLS = "null, null, null, null, null, null, null"
SHIFTED = "select * replace (trip_date::timestamp + interval 12 hour as trip_date) from {t}"


@pytest.mark.parametrize(
    ("table", "query"),
    [
        ("fct_daily_revenue", f"from {{t}} union all select date '2024-02-01', {NULLS}"),
        (
            "fct_daily_revenue",
            f"select * replace (trip_date::timestamp as trip_date) from {{t}} "
            f"union all select timestamp '2024-01-03 12:00', {NULLS}",
        ),
        ("fct_daily_revenue", SHIFTED),
        ("fct_zone_demand", SHIFTED),
        (
            "fct_zone_demand",
            "select * replace (trip_date::timestamp + "
            "case when rowid = 0 then interval 1 minute else interval 0 minute end as trip_date) "
            "from {t}",
        ),
    ],
    ids=["null-row-new-day", "null-row-known-day", "shifted-days", "shifted-zones", "one-row"],
)
def test_metrics_see_rows_and_exact_dates(
    clean_build: CleanBuild, tmp_path: Path, table: str, query: str
) -> None:
    """Daily metrics skip empty values and the time of day, so these change none of them."""
    db_path = tmp_path / clean_build.db_path.name
    shutil.copy(clean_build.db_path, db_path)
    before = mart_metrics(db_path)

    with duckdb.connect(str(db_path)) as con:
        con.execute(f"create or replace table main.{table} as {query.format(t=f'main.{table}')}")

    assert mart_metrics(db_path) != before


def test_empty_marts_can_be_measured(clean_build: CleanBuild, tmp_path: Path) -> None:
    db_path = tmp_path / clean_build.db_path.name
    shutil.copy(clean_build.db_path, db_path)
    with duckdb.connect(str(db_path)) as con:
        con.execute("delete from main.fct_daily_revenue")
        con.execute("delete from main.fct_zone_demand")

    metrics = mart_metrics(db_path)

    for model, columns in (("fct_daily_revenue", 8), ("fct_zone_demand", 6)):
        assert {key[1:]: value for key, value in metrics.items() if key[0] == model} == {
            ("column_count", None): columns,
            ("row_count", None): 0,
            ("date_sum", None): 0,
        }


@pytest.fixture
def marts(clean_build: CleanBuild, tmp_path: Path) -> Path:
    """A private copy of the built warehouse."""
    return Path(shutil.copy(clean_build.db_path, tmp_path))


def execute(db_path: Path, sql: str) -> None:
    with duckdb.connect(str(db_path)) as con:
        con.execute(sql)


def test_digest_sees_one_changed_cell(marts: Path) -> None:
    columns = rows(
        marts,
        """
        select table_name, column_name, data_type from information_schema.columns
        where table_schema = 'main' and (table_name like 'fct_%' or table_name like 'dim_%')
        """,
    )
    file = marts.read_bytes()
    before = warehouse.mart_digests(marts)
    assert marts.read_bytes() == file
    assert before.keys() == {table for table, *_ in columns}
    assert before.keys() == {"dim_zones", "fct_daily_revenue", "fct_zone_demand"}

    for table, column, kind in columns:
        other = f"{column} || '?'" if kind == "VARCHAR" else f"{column} + 1"
        execute(
            marts,
            f"update main.{table} set {column} = {other} "
            f"where rowid = (select max(rowid) from main.{table})",
        )
        after = warehouse.mart_digests(marts)
        assert {name for name in after if after[name] != before[name]} == {table}, column
        before = after


@pytest.mark.parametrize(
    "change",
    [
        "alter table main.dim_zones add column note varchar",
        "alter table main.dim_zones drop column service_zone",
        "alter table main.dim_zones rename borough to area",
        "insert into main.dim_zones from main.dim_zones limit 1",
        "delete from main.dim_zones where zone_id = '4'",
        "update main.dim_zones set borough = zone_name, zone_name = borough",
        "update main.dim_zones set service_zone = "
        "case zone_id when '4' then 'Airports' when '132' then 'Yellow Zone' else service_zone end",
    ],
    ids=[
        "extra-empty-column",
        "lost-column",
        "renamed-column",
        "same-row-twice",
        "lost-row",
        "swapped-columns",
        "swapped-between-rows",
    ],
)
def test_digest_sees_an_extra_column_or_row(marts: Path, change: str) -> None:
    before = warehouse.mart_digests(marts)

    execute(marts, change)

    after = warehouse.mart_digests(marts)
    assert {name for name in after if after[name] != before[name]} == {"dim_zones"}


def test_digest_does_not_mix_up_cells(marts: Path) -> None:
    """Empty is not a word, and text cannot move from one column to the next."""
    cells = ["null, null", "'', ''", "'None', 'None'", "'NULL', 'NULL'"]
    for between in (",", ", ", "|", "\t", "\n", "', '", "\x1f"):
        text = between.replace("'", "''")
        cells += [f"'a{text}b', 'c'", f"'a', 'b{text}c'"]
    digests = set()
    for values in cells:
        execute(
            marts,
            "create or replace table main.dim_zones as "
            f"select '4' as zone_id, * from (values ({values})) v(borough, zone_name)",
        )
        digests.add(warehouse.mart_digests(marts)["dim_zones"])

    assert len(digests) == len(cells)


def test_digest_ignores_types_and_row_order(marts: Path) -> None:
    before = warehouse.mart_digests(marts)

    change_types_and_order(marts)

    assert warehouse.mart_digests(marts) == before


@pytest.fixture
def small_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "warehouse.duckdb"
    execute(db_path, "create table trips as select 'Z146' as zone, 2 as trips")
    return db_path


def test_first_rows_shows_the_values(small_db: Path) -> None:
    sql = "from trips union all select 'Z57', 1 order by trips desc"
    assert warehouse.first_rows(small_db, sql) == "Z146, 2\nZ57, 1"
    assert warehouse.first_rows(small_db, "from trips where trips > 2") == ""


def test_first_rows_are_limited(small_db: Path) -> None:
    long = warehouse.first_rows(
        small_db, "select n, repeat('x', 1000) from range(100) r(n) order by n"
    )
    assert [line.split(", ")[0] for line in long.splitlines()] == ["0", "1", "2", "3", "4"]
    assert "x" * 30 in long
    assert "x" * 41 not in long

    wide = warehouse.first_rows(
        small_db, f"select {', '.join(['repeat($$y$$, 1000)'] * 50)} from range(5)"
    )
    assert 300 < len(wide) <= 600


def test_first_rows_can_be_stored(small_db: Path) -> None:
    """Postgres refuses a NUL character, and the whole incident would be lost with it."""
    text = warehouse.first_rows(small_db, "select 'Z1' || chr(0) || '46'")

    assert "Z1" in text
    assert "46" in text
    assert "\0" not in text


def test_first_rows_cannot_reach_files_or_write(
    small_db: Path, tmp_path: Path, secret_pid: int
) -> None:
    """dbt compiles the SQL from models, and a patch writes those."""
    canary = tmp_path / "canary.txt"
    canary.write_text(FAKE_SECRET)
    read = f"select content from read_text('{canary}')"
    attacks = [
        read,
        f"select content from read_text('/proc/{secret_pid}/environ')",
        f"set enable_external_access = true; {read}",
        f"copy trips to '{tmp_path / 'out.csv'}'",
        f"attach '{tmp_path / 'other.duckdb'}' as other",
        "delete from trips returning *",
        "create table more as from trips",
        "select no_such_column from trips",
        "this is not SQL",
    ]
    before = files(tmp_path)

    assert [sql for sql in attacks if warehouse.first_rows(small_db, sql) != ""] == []

    assert files(tmp_path) == before
    assert warehouse.first_rows(small_db, "from trips") == "Z146, 2"


def test_first_rows_uses_the_limits_of_the_other_queries(small_db: Path) -> None:
    names = ("memory_limit", "enable_external_access", "lock_configuration")
    settings = ", ".join(f"current_setting('{name}')" for name in names)

    assert warehouse.first_rows(small_db, f"select {settings}") == "488.2 MiB, False, True"


def test_first_rows_without_a_warehouse(tmp_path: Path) -> None:
    """A locked or missing file must not hide the failure that is being reported."""
    assert warehouse.first_rows(tmp_path / "none.duckdb", "select 1") == ""
    assert list(tmp_path.iterdir()) == []
