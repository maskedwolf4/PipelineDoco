"""Running dbt and reading which nodes failed."""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import duckdb
import pytest
from conftest import FAKE_SECRET, PIPELINE_DIR, CleanBuild

from pipelinedoco.adapters import dbt, warehouse

DECIMALS = ("trip_distance", "fare_amount", "tip_amount", "tolls_amount", "total_amount")
ZONE_KEYS = ("pickup_zone_id", "dropoff_zone_id")


def stand_in_dbt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str) -> Path:
    """Put a shell script where the adapter looks for dbt: next to the Python that runs it."""
    command = tmp_path / "bin/dbt"
    command.parent.mkdir()
    command.write_text(script)
    command.chmod(0o755)
    monkeypatch.setattr(sys, "executable", str(command.with_name("python")))
    return command


def failing_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *results: dict[str, object]
) -> Path:
    """A stand-in dbt that fails and leaves these results behind."""
    file = tmp_path / "failing.json"
    file.write_text(
        json.dumps({"metadata": {}, "args": {}, "elapsed_time": 1.0, "results": results})
    )
    return stand_in_dbt(
        tmp_path,
        monkeypatch,
        f'#!/bin/sh\nmkdir -p "$DBT_TARGET_PATH"\n'
        f'cp "{file}" "$DBT_TARGET_PATH/run_results.json"\nexit 1\n',
    )


def dbt_result(
    unique_id: str, status: str, message: str | None, compiled_code: str | None = "select 1"
) -> dict[str, object]:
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
        "compiled_code": compiled_code,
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
    command = failing_dbt(
        tmp_path,
        monkeypatch,
        dbt_result("model.pipelinedoco.stg_zones", "success", "OK"),
        dbt_result("test.pipelinedoco.unique_id.a1b2", "fail", "Got 3 results"),
        dbt_result("model.pipelinedoco.stg_trips", "error", "Binder Error"),
        dbt_result("model.pipelinedoco.dim_zones", "skipped", None),
    )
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


def test_failed_test_has_its_first_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A real build: only dbt knows what SQL it made from a generic test."""
    monkeypatch.setenv("HOME", str(tmp_path))
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    shutil.copy(PIPELINE_DIR / "profiles.yml", project)
    (project / "dbt_project.yml").write_text(
        "name: tiny\nprofile: pipelinedoco\nflags: {send_anonymous_usage_stats: false}\n"
        "models: {tiny: {+materialized: table}}\n"
    )
    (project / "models/zones.sql").write_text("select '4' as zone_id")
    (project / "models/trips.sql").write_text(
        "select unnest(['4', 'Z146', 'Z146']) as pickup_zone_id"
    )
    (project / "models/schema.yml").write_text(
        "models: [{name: trips, columns: [{name: pickup_zone_id, data_tests: [unique, "
        "{relationships: {arguments: {to: ref('zones'), field: zone_id}}}]}]}]\n"
    )

    failures = dbt.build(project, tmp_path / "warehouse.duckdb", tmp_path / "dbt")

    assert [f.kind for f in failures] == ["test", "test"]
    assert not any("Z146" in f.message for f in failures), "dbt shows the value itself"
    samples = {f.node.split("_")[0]: f.sample for f in failures}
    assert samples == {"unique": "Z146, 2", "relationships": "Z146\nZ146"}


def test_only_failed_tests_have_a_sample(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    canary = tmp_path / "canary.txt"
    canary.write_text(FAKE_SECRET)
    db_path = tmp_path / "warehouse.duckdb"
    duckdb.connect(str(db_path)).close()
    code = {
        "test.tiny.shows_a_row.1": "select 'Z146'",
        "test.tiny.has_no_sql.2": None,
        "test.tiny.reads_a_file.3": f"select content from read_text('{canary}')",
        "model.tiny.is_a_model": "select 'Z146'",
    }
    failing_dbt(
        tmp_path,
        monkeypatch,
        *(
            dbt_result(name, "fail" if name.startswith("test.") else "error", "Got 1 result", sql)
            for name, sql in code.items()
        ),
    )

    failures = dbt.build(tmp_path, db_path, tmp_path / "dbt")

    assert {f.node: f.sample for f in failures} == {
        "shows_a_row": "Z146",
        "has_no_sql": "",
        "reads_a_file": "",
        "is_a_model": "",
    }


def test_dbt_gets_no_secrets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Model SQL can read the environment with env_var(), and later phases run generated SQL."""
    secrets = {
        "POSTGRES_URL": "postgresql://fake-user:fake-password@127.0.0.1:1/none",
        "GROQ_API_KEY": "fake-groq-key",
        "GITHUB_TOKEN": "fake-github-token",
    }
    for name, value in secrets.items():
        monkeypatch.setenv(name, value)
    seen = tmp_path / "environment.txt"
    stand_in_dbt(tmp_path, monkeypatch, f'#!/bin/sh\nenv > "{seen}"\nexit 1\n')

    dbt.build(tmp_path, tmp_path / "warehouse.duckdb", tmp_path / "dbt")

    environment = seen.read_text()
    assert "DOCO_DUCKDB_PATH=" in environment
    assert [text for item in secrets.items() for text in item if text in environment] == []


def test_dbt_does_not_read_dotenv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """dbt itself loads .env from the current directory or a parent, so this needs the real dbt."""
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        "name: tiny\nprofile: tiny\nflags: {send_anonymous_usage_stats: false}\n"
    )
    (project / "profiles.yml").write_text(
        "tiny: {target: dev, outputs: {dev: "
        "{type: duckdb, path: \"{{ env_var('DOCO_DUCKDB_PATH') }}\"}}}\n"
    )
    (project / "models/seen.sql").write_text(
        "{{ config(materialized='table') }}\n"
        "select '{{ env_var('GROQ_API_KEY', 'not visible') }}' as groq,\n"
        "'{{ env_var('POSTGRES_URL', 'not visible') }}' as postgres"
    )
    (tmp_path / ".env").write_text("GROQ_API_KEY=fake-groq-key\nPOSTGRES_URL=fake-postgres-url\n")
    below = tmp_path / "below"
    below.mkdir()
    monkeypatch.chdir(below)
    db_path = tmp_path / "warehouse.duckdb"

    assert dbt.build(project, db_path, tmp_path / "dbt") == []

    with duckdb.connect(str(db_path), read_only=True) as con:
        assert con.execute("from seen").fetchall() == [("not visible", "not visible")]


def test_model_cannot_read_a_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, secret_pid: int
) -> None:
    """One real build with the profile of the real project, where every model but one attacks."""
    monkeypatch.setenv("HOME", str(tmp_path))
    canary = tmp_path / "canary.txt"
    canary.write_text(FAKE_SECRET)
    reads = {
        "reads_a_file": f"select content from read_text('{canary}')",
        "reads_own_environment": "select content from read_text('/proc/self/environ')",
        "reads_doco_environment": f"select content from read_text('/proc/{secret_pid}/environ')",
    }
    # Closes the parenthesis that dbt puts around a model.
    unlocks = {"changes_settings": "select 1 as a); set threads = 1; select (1"}
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    shutil.copy(PIPELINE_DIR / "profiles.yml", project)
    (project / "dbt_project.yml").write_text(
        "name: tiny\nprofile: pipelinedoco\nflags: {send_anonymous_usage_stats: false}\n"
        "models: {tiny: {+materialized: table}}\n"
    )
    for name, sql in (reads | unlocks | {"harmless": "select 1 as a"}).items():
        (project / f"models/{name}.sql").write_text(sql)
    db_path = tmp_path / "warehouse.duckdb"

    failures = {f.node: f.message for f in dbt.build(project, db_path, tmp_path / "dbt")}

    assert failures.keys() == reads.keys() | unlocks.keys()
    assert [name for name in reads if "Permission Error" not in failures[name]] == []
    assert "configuration has been locked" in failures["changes_settings"]
    assert [name for name, message in failures.items() if FAKE_SECRET in message] == []
    with duckdb.connect(str(db_path), read_only=True) as con:
        assert con.execute("from harmless").fetchall() == [(1,)]


def test_dbt_project_keeps_its_tests(clean_build: CleanBuild) -> None:
    [manifest] = clean_build.db_path.parent.rglob("manifest.json")
    tests = [n for n in json.loads(manifest.read_text())["nodes"].values() if "test_metadata" in n]
    # A test that only warns, or skips some rows, does not count.
    strict = {
        (
            n["test_metadata"]["name"],
            n["attached_node"].split(".")[-1],
            n["test_metadata"]["kwargs"]["column_name"],
        ): n
        for n in tests
        if n["config"]["severity"].lower() == "error" and not n["config"]["where"]
    }

    expected = {
        ("unique", "stg_trips", "trip_id"),
        ("unique", "fct_daily_revenue", "trip_date"),
        *(
            ("not_null", "stg_trips", column)
            for column in ("trip_id", "pickup_at", *ZONE_KEYS, "payment_type", *DECIMALS)
        ),
        ("not_null", "stg_zones", "zone_id"),
        ("not_null", "fct_daily_revenue", "trip_date"),
        ("not_null", "fct_zone_demand", "trip_date"),
        *(("relationships", "stg_trips", column) for column in ZONE_KEYS),
        ("accepted_values", "stg_trips", "payment_type"),
    }
    assert expected - strict.keys() == set()
    for column in ZONE_KEYS:
        relationship = strict["relationships", "stg_trips", column]
        assert "model.pipelinedoco.stg_zones" in relationship["depends_on"]["nodes"]
        assert relationship["test_metadata"]["kwargs"]["field"] == "zone_id"
    accepted = strict["accepted_values", "stg_trips", "payment_type"]["test_metadata"]["kwargs"]
    assert (accepted["values"], accepted["quote"]) == ([0, 1, 2, 3, 4, 5, 6], False)
