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
from conftest import CleanBuild

from pipelinedoco.adapters import warehouse

DAILY_TOTALS = (
    "trip_count",
    "card_trip_count",
    "fare_total",
    "tip_total",
    "tolls_total",
    "revenue_total",
    "distance_total",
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


def mart_metrics(db_path: Path) -> dict[tuple[str, str, date | None], float]:
    return {
        (m.model, m.metric, m.batch_date): m.value
        for m in warehouse.collect_metrics(db_path, "run-1")
        if m.model.startswith(("fct_", "dim_"))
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
        ("stg_trips", "median_fare"),
        *(("stg_trips", f"hour_share_{hour:02}") for hour in range(24)),
    }

    with duckdb.connect(str(db_path)) as con:
        con.execute(change)
    metrics = warehouse.collect_metrics(db_path, "run-1")

    assert {(m.model, m.metric) for m in metrics} == healthy - {raw_fare}
    raw_counts = [m for m in metrics if (m.model, m.metric) == ("raw.trips", "trip_count")]
    assert {m.batch_date: m.value for m in raw_counts} == dict.fromkeys(warehouse.BATCH_DAYS, 24)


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


def test_checksum_ignores_types_and_order(clean_build: CleanBuild, tmp_path: Path) -> None:
    """A correct fix may change a column's type or place, and must not fail for it."""
    db_path = tmp_path / clean_build.db_path.name
    shutil.copy(clean_build.db_path, db_path)
    before = mart_metrics(db_path)
    assert ("dim_zones", "checksum", None) in before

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

    assert mart_metrics(db_path) == before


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

    for model in ("fct_daily_revenue", "fct_zone_demand"):
        assert {key[1:]: value for key, value in metrics.items() if key[0] == model} == {
            ("row_count", None): 0,
            ("date_sum", None): 0,
        }
