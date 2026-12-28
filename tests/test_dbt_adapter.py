"""Running dbt and reading which nodes failed."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb
import pytest
from conftest import PIPELINE_DIR, CleanBuild

# isort: split
from pipelinedoco.adapters import dbt, warehouse


def dbt_result(unique_id: str, status: str, message: str | None) -> dict[str, object]:
    return {
        "status": status,
        "timing": [],
        "thread_id": "Thread-1",
        "execution_time": 0.1,
        "adapter_response": {},
        "message": message,
        "failures": None,
        "unique_id": unique_id,
        "compiled": True,
        "compiled_code": "select 1",
        "relation_name": None,
        "batch_results": None,
    }


def test_clean_build_passes(clean_build: CleanBuild) -> None:
    assert clean_build.load_failures == []
    assert clean_build.build_failures == []

    with duckdb.connect(str(clean_build.db_path), read_only=True) as con:
        built = con.execute(
            "select table_name from information_schema.tables where table_schema = 'main'"
        ).fetchall()
        raw = con.execute(
            "select count(*), sum(fare_amount::decimal(12, 2)) from raw.trips"
        ).fetchone()
        mart = con.execute(
            "select sum(trip_count), sum(fare_total) from main.fct_daily_revenue"
        ).fetchone()
    assert {name for (name,) in built} >= {
        "stg_trips",
        "stg_zones",
        "int_trips_enriched",
        "fct_daily_revenue",
        "fct_zone_demand",
        "dim_zones",
    }
    assert raw is not None
    assert raw[0] == 744
    assert mart == raw


def test_renamed_column_fails_in_stg_trips(doco_home: Path) -> None:
    db_path = doco_home / "warehouse.duckdb"
    assert warehouse.load_landing(db_path) == []
    with duckdb.connect(str(db_path)) as con:
        con.execute("alter table raw.trips rename fare_amount to fare_amt")

    failures = dbt.build(PIPELINE_DIR, db_path, doco_home / "dbt")

    assert failures, "dbt passed although staging reads a column that is gone"
    assert (failures[0].node, failures[0].kind) == ("stg_trips", "model")
    # DuckDB suggests the new name only when staging reads the column through a table alias.
    assert "fare_amt" in failures[0].message


def test_stale_run_results_are_not_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A stand-in dbt command fails normally once, then crashes before it writes any results."""
    results = tmp_path / "failing.json"
    results.write_text(
        json.dumps(
            {
                "metadata": {},
                "args": {},
                "elapsed_time": 1.0,
                "results": [
                    dbt_result("model.pipelinedoco.stg_zones", "success", "OK"),
                    dbt_result("test.pipelinedoco.unique_id.a1b2", "fail", "Got 3 results"),
                    dbt_result("model.pipelinedoco.stg_trips", "error", "Binder Error"),
                    dbt_result("model.pipelinedoco.dim_zones", "skipped", None),
                ],
            }
        )
    )
    command = tmp_path / "bin/dbt"
    command.parent.mkdir()
    command.write_text(
        f'#!/bin/sh\nmkdir -p "$DBT_TARGET_PATH"\n'
        f'cp "{results}" "$DBT_TARGET_PATH/run_results.json"\nexit 1\n'
    )
    command.chmod(0o755)
    monkeypatch.setattr(sys, "executable", str(command.with_name("python")))
    args = (tmp_path, tmp_path / "warehouse.duckdb", tmp_path / "dbt")

    failures = dbt.build(*args)
    assert [(f.node, f.kind, f.message) for f in failures] == [
        ("unique_id", "test", "Got 3 results"),
        ("stg_trips", "model", "Binder Error"),
    ]

    command.write_text("#!/bin/sh\necho 'Could not find profile'\nexit 2\n")
    [crash] = dbt.build(*args)

    assert (crash.node, crash.kind) == ("dbt", "model")
    assert "Could not find profile" in crash.message
