"""Loading the landing files, restoring them, and measuring the result."""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, NoReturn

import duckdb
import pytest
from conftest import CleanBuild

from pipelinedoco.adapters import warehouse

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
        ("fct_daily_revenue", "trip_count"),
        ("fct_daily_revenue", "fare_total"),
        ("stg_trips", "median_fare"),
        *(("stg_trips", f"hour_share_{hour:02}") for hour in range(24)),
    }

    with duckdb.connect(str(db_path)) as con:
        con.execute(change)
    metrics = warehouse.collect_metrics(db_path, "run-1")

    assert {(m.model, m.metric) for m in metrics} == healthy - {raw_fare}
    raw_counts = [m for m in metrics if (m.model, m.metric) == ("raw.trips", "trip_count")]
    assert {m.batch_date: m.value for m in raw_counts} == dict.fromkeys(warehouse.BATCH_DAYS, 24)
