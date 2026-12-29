"""Every fault breaks one thing in a known way, at the right place, and can be undone."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import tomllib
from collections import Counter
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Any, NamedTuple

import duckdb
import pytest
from conftest import PIPELINE_DIR, CleanBuild
from test_detector import NEW_YEAR, WORKDAY, numbers
from test_pipeline import files, rows

from pipelinedoco import faults
from pipelinedoco.adapters import warehouse
from pipelinedoco.core.contracts import FaultApplied, Incident, NodeResult, Run, RunOutput
from pipelinedoco.detector import detect
from pipelinedoco.faults import FAULTS

FAULT_IDS = ("F01", "F02", "F03")
CATALOG = tomllib.loads(
    (PIPELINE_DIR.parent / "evals/golden/fault_catalog.toml").read_text(encoding="utf-8")
)["fault"]
SEEDS = {fault["id"]: range(1, sum(fault["variants"].values()) + 1) for fault in CATALOG}
ZONES = "zones/zones.parquet"


class Table(NamedTuple):
    types: dict[str, str]
    rows: list[dict[str, Any]]


class Broken(NamedTuple):
    applied: FaultApplied
    tables: dict[str, Table]


Break = Callable[[str, int], Broken]


def read(folder: Path) -> dict[str, Table]:
    """Every file under the folder, so that tests compare data and not parquet bytes."""
    tables = {}
    with duckdb.connect() as con:
        for name in files(folder):
            key = '"LocationID"' if name == ZONES else "trip_id"
            result = con.execute(f"select * from read_parquet('{folder / name}') order by {key}")
            types = {column: str(kind) for column, kind, *_ in result.description or []}
            tables[name] = Table(
                types, [dict(zip(types, row, strict=True)) for row in result.fetchall()]
            )
    return tables


def break_landing(synthetic_clean: Path, home: Path, fault: str, seed: int) -> Broken:
    shutil.copytree(synthetic_clean, home / "clean")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("DOCO_HOME", str(home))
        warehouse.restore_landing()
        applied = FAULTS[fault].apply(seed)
    assert (FAULTS[fault].id, applied.fault, applied.seed) == (fault, fault, seed)
    return Broken(applied, read(home / "landing"))


@pytest.fixture(scope="module")
def clean(synthetic_clean: Path) -> dict[str, Table]:
    return read(synthetic_clean)


@pytest.fixture(scope="module")
def broken(synthetic_clean: Path, tmp_path_factory: pytest.TempPathFactory) -> Break:
    """The landing files after one fault. Each fault and seed is applied once for all tests."""

    @cache
    def apply_once(fault: str, seed: int) -> Broken:
        home = tmp_path_factory.mktemp(f"{fault}-{seed}")
        return break_landing(synthetic_clean, home, fault, seed)

    return apply_once


def renamed(table: Table, old: str, new: str) -> Table:
    def rename[T](row: dict[str, T]) -> dict[str, T]:
        return {new if name == old else name: value for name, value in row.items()}

    return Table(rename(table.types), [rename(row) for row in table.rows])


def test_f01_seeds_rename_different_columns(broken: Break) -> None:
    columns = [broken("F01", seed).applied.details["column"] for seed in range(1, 7)]

    assert len(set(columns)) == 6
    assert broken("F01", 1).applied.details == {"column": "fare_amount", "new_name": "fare_amt"}


def test_f01_columns_are_used_by_staging(broken: Break) -> None:
    """A renamed column that staging never reads would be a silent fault."""
    staging = (PIPELINE_DIR / "models/staging/stg_trips.sql").read_text()

    for seed in range(1, 7):
        column = broken("F01", seed).applied.details["column"]
        assert re.search(rf"\b{column}\b", staging, re.IGNORECASE), column


@pytest.mark.parametrize("seed", range(1, 7))
def test_f01_changes_every_file_and_keeps_values(
    broken: Break, clean: dict[str, Table], seed: int
) -> None:
    applied, tables = broken("F01", seed)
    old, new = applied.details["column"], applied.details["new_name"]

    assert old != new
    assert tables == {
        name: table if name == ZONES else renamed(table, old, new) for name, table in clean.items()
    }


@pytest.mark.parametrize("seed", range(1, 7))
def test_f02_column_is_text_and_values_survive(
    broken: Break, clean: dict[str, Table], seed: int
) -> None:
    applied, tables = broken("F02", seed)
    column = applied.details["column"]

    assert tables.keys() == clean.keys()
    assert tables[ZONES] == clean[ZONES]
    for name in clean.keys() - {ZONES}:
        assert tables[name].types == clean[name].types | {column: "VARCHAR"}
        for row, original in zip(tables[name].rows, clean[name].rows, strict=True):
            text = row[column]
            assert row == original | {column: text}
            assert re.sub(r"[^0-9.-]", "", text) == f"{original[column]:.2f}"
            assert "$-" not in text, "a negative amount is written -$3.00"
            with pytest.raises(ValueError, match="could not convert"):
                float(text)


def test_f02_seeds_give_different_columns_or_formats(broken: Break) -> None:
    seen = set()
    for seed in range(1, 7):
        applied, tables = broken("F02", seed)
        assert applied.details.keys() == {"column", "format"}
        column = applied.details["column"]
        [text_format] = {
            re.sub(r"[0-9.-]", "", row[column])
            for name, table in tables.items()
            if name != ZONES
            for row in table.rows
        }
        seen.add((column, text_format))

    assert len(seen) == 6
    assert {column for column, _ in seen} <= {
        "fare_amount",
        "total_amount",
        "tip_amount",
        "tolls_amount",
        "trip_distance",
    }


@pytest.mark.parametrize("seed", [1, 2, 3, 40])
def test_f03_duplicates_one_day_only(broken: Break, clean: dict[str, Table], seed: int) -> None:
    applied, tables = broken("F03", seed)
    day = warehouse.BATCH_DAYS[(seed * 7) % 31]
    changed = f"trips/{day}.parquet"

    assert tables.keys() == clean.keys()
    assert [name for name in clean if tables[name] != clean[name]] == [changed]
    assert tables[changed].types == clean[changed].types
    rows, original = tables[changed].rows, clean[changed].rows
    assert [row for i, row in enumerate(rows) if i == 0 or row != rows[i - 1]] == original
    copies = Counter(row["trip_id"] for row in rows)
    assert max(copies.values()) == 2
    added = len(rows) - len(original)
    assert applied.details == {"batch_date": str(day), "rows": str(added)}
    # 10, 20 or 30% of 24 trips, however the share is rounded.
    assert added in {2, 3, 4, 5, 7, 8}


@pytest.mark.parametrize("fault", FAULT_IDS)
def test_same_seed_same_result(
    broken: Break, synthetic_clean: Path, tmp_path: Path, fault: str
) -> None:
    assert break_landing(synthetic_clean, tmp_path, fault, 2) == broken(fault, 2)


@pytest.mark.parametrize("fault", FAULT_IDS)
def test_different_seeds_differ(broken: Break, fault: str) -> None:
    assert broken(fault, 1).tables != broken(fault, 2).tables


@pytest.mark.parametrize("fault", FAULT_IDS)
def test_broken_files_still_load(doco_home: Path, fault: str) -> None:
    """These faults must fail in dbt. A load failure would be a different kind of incident."""
    FAULTS[fault].apply(1)

    assert warehouse.load_landing(doco_home / "warehouse.duckdb") == []


def test_faults_do_not_stack(broken: Break, doco_home: Path) -> None:
    FAULTS["F03"].apply(1)
    FAULTS["F01"].apply(1)

    assert read(doco_home / "landing") == broken("F01", 1).tables


@pytest.mark.parametrize("fault", FAULT_IDS)
def test_revert_restores_clean(doco_home: Path, fault: str) -> None:
    before = files(doco_home)

    FAULTS[fault].apply(1)

    after = files(doco_home)
    assert after.keys() == before.keys(), "apply added or removed files"
    changed = {name for name in before if after[name] != before[name]}
    assert changed
    assert all(name.startswith("landing/trips/") for name in changed)

    FAULTS[fault].revert()

    assert files(doco_home) == before


def test_every_fault_of_the_catalog_exists() -> None:
    assert FAULTS.keys() == SEEDS.keys()


@pytest.mark.parametrize("seed", [0, -1])
@pytest.mark.parametrize("fault", SEEDS)
def test_seed_below_1_is_rejected(doco_home: Path, fault: str, seed: int) -> None:
    before = files(doco_home)

    with pytest.raises(ValueError):
        FAULTS[fault].apply(seed)

    assert files(doco_home) == before


# F04 and later, on a month with the hours of a real one: 12 busy zones, 3 quiet ones and 2 unused.
# dbt itself does not run again. The SQL that it compiled for the shared build does.

LATER_FAULTS = ("F04", "F06", "F07", "F08", "F09", "F10", "F11", "B01")
BUSY = [132, 161, 237, 236, 162, 230, 186, 142, 138, 239, 170, 163]
QUIET, UNUSED = [4, 24, 88], [1, 264]
MONEY = {
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
}
MONTH_SQL = f"""
create table month as
with copies as (
    select t.*, k, row_number() over (order by t.trip_id, k) as n
    from trips t cross join range(20) copies(k)
    where k < if(t.tpep_pickup_datetime < '2024-01-02', {list(NEW_YEAR)}, {list(WORKDAY)})
              [1 + hour(t.tpep_pickup_datetime)]
)
select * exclude (k, n) replace (
    tpep_pickup_datetime + k * interval 2 minute as tpep_pickup_datetime,
    tpep_dropoff_datetime + k * interval 2 minute as tpep_dropoff_datetime,
    if(n % 97 = 5, {QUIET}[1 + n % 3], {BUSY}[1 + n % 12])::integer as "PULocationID",
    {BUSY + QUIET}[1 + n % 15]::integer as "DOLocationID",
    if(n % 5 < 4, 1, 2 + n % 3)::bigint as payment_type,
    1.25::double as "Airport_fee",
    md5(trip_id || k) as trip_id
)
from copies
"""


class Pipeline(NamedTuple):
    """One run over the landing files that a fault left behind."""

    applied: FaultApplied | None
    db_path: Path
    out: RunOutput
    digest: list[tuple[Any, ...]]  # equal when the raw tables have the same columns and rows


Pipe = Callable[[str, int], Pipeline]


@pytest.fixture(scope="module")
def month(synthetic_clean: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A clean/ folder like the shared one, with about 4,000 trips and the hours of real days."""
    clean = tmp_path_factory.mktemp("month") / "clean"
    (clean / "trips").mkdir(parents=True)
    (clean / "zones").mkdir()
    with duckdb.connect() as con:
        con.execute(f"create table trips as from '{synthetic_clean}/trips/*.parquet'")
        con.execute(MONTH_SQL)
        for day in warehouse.BATCH_DAYS:
            con.execute(
                f"copy (from month where tpep_pickup_datetime::date = '{day}' order by trip_id) "
                f"to '{clean}/trips/{day}.parquet' (format parquet)"
            )
        con.execute(
            f"""
            copy (
                select unnest({sorted(BUSY + QUIET + UNUSED)})::bigint as "LocationID",
                       'Borough' as "Borough", 'Zone ' || "LocationID" as "Zone",
                       'Yellow Zone' as "service_zone"
            ) to '{clean / ZONES}' (format parquet)
            """
        )
    return clean


def replay(db_path: Path, clean_build: CleanBuild) -> list[NodeResult]:
    """Build and test the models as dbt did in the shared build. Stops at a broken model."""
    results = json.loads((clean_build.db_path.parent / "dbt/target/run_results.json").read_text())
    failures = []
    with duckdb.connect(str(db_path)) as con:
        for result in results["results"]:
            kind, _, node = result["unique_id"].split(".")[:3]
            if kind == "test":
                found = len(con.execute(result["compiled_code"]).fetchall())
                if found:
                    message = f"Got {found} results, configured to fail if != 0"
                    failures.append(NodeResult(node=node, kind="test", message=message))
                continue
            try:
                con.execute(f"create table {result['relation_name']} as {result['compiled_code']}")
            except duckdb.Error as exc:
                return [*failures, NodeResult(node=node, kind="model", message=str(exc))]
    return failures


def judge(out: RunOutput, clean: Pipeline) -> Incident | None:
    return detect(out, clean.out.snapshots, clean.out.metrics)


@pytest.fixture(scope="module")
def pipe(month: Path, clean_build: CleanBuild, tmp_path_factory: pytest.TempPathFactory) -> Pipe:
    """The run after one fault, or after none for `pipe("", 0)`. Each one happens once."""

    @cache
    def run_once(fault: str, seed: int) -> Pipeline:
        home = tmp_path_factory.mktemp(f"{fault}-{seed}")
        (home / "clean").symlink_to(month)
        db_path = home / "warehouse.duckdb"
        with pytest.MonkeyPatch.context() as patch:
            patch.setenv("DOCO_HOME", str(home))
            warehouse.restore_landing()
            applied = FAULTS[fault].apply(seed) if fault else None
            snapshots = warehouse.landing_schemas("run-2")
            assert warehouse.load_landing(db_path) == []
        digest = raw_digest(db_path)
        shutil.rmtree(home / "landing")
        failures = replay(db_path, clean_build)
        now = datetime.now(UTC)
        out = RunOutput(
            run=Run(id="run-2", target="duckdb", started_at=now, finished_at=now, git_sha="abc123"),
            snapshots=snapshots,
            metrics=[] if failures else warehouse.collect_metrics(db_path, "run-2"),
            failures=failures,
        )
        return Pipeline(applied, db_path, out, digest)

    return run_once


def raw_digest(db_path: Path) -> list[tuple[Any, ...]]:
    columns = rows(
        db_path,
        "select table_name, column_name, data_type from duckdb_columns() "
        "where schema_name = 'raw' order by all",
    )
    return columns + rows(
        db_path,
        "select 'trips', count(*), sum(hash(t)) from raw.trips t "
        "union all select 'zones', count(*), sum(hash(z)) from raw.zones z",
    )


def types(result: Pipeline, table: str = "raw.trips") -> dict[str, str]:
    return {name: kind for name, kind, *_ in rows(result.db_path, f"describe {table}")}


def both(broken_run: Pipeline, clean: Pipeline, sql: str) -> list[tuple[Any, ...]]:
    """Query `b`, the trips after the fault, joined with `a`, the same trips before it."""
    with duckdb.connect() as con:
        con.execute(f"attach '{broken_run.db_path}' as broken (read_only)")
        con.execute(f"attach '{clean.db_path}' as clean (read_only)")
        return con.execute(
            f"with b as (from broken.raw.trips), a as (from clean.raw.trips) {sql}"
        ).fetchall()


def changes(broken_run: Pipeline, clean: Pipeline) -> dict[str, set[date]]:
    """Column -> the batch days on which a value of it changed. Fails when a trip is lost or new."""
    columns = sorted(types(clean).keys() & types(broken_run).keys())
    days = ", ".join(
        f'list(distinct a._batch_date) filter (a."{column}"::varchar is distinct from '
        f'b."{column}"::varchar)'
        for column in columns
    )
    [(lost, new, *found)] = both(
        broken_run,
        clean,
        f"select count(*) filter (b.trip_id is null), count(*) filter (a.trip_id is null), {days} "
        "from a full join b using (trip_id, _batch_date)",
    )
    assert (lost, new) == (0, 0)
    return {column: set(days) for column, days in zip(columns, found, strict=True) if days}


def days_from(first: int) -> set[date]:
    return set(warehouse.BATCH_DAYS[first - 1 :])


def test_clean_month_is_healthy_from_end_to_end(pipe: Pipe) -> None:
    clean = pipe("", 0)

    assert clean.out.failures == []
    assert judge(clean.out, clean) is None
    assert detect(clean.out, None, []) is None


@pytest.mark.parametrize("fault", LATER_FAULTS)
def test_every_variant_differs(pipe: Pipe, fault: str) -> None:
    runs = [pipe(fault, seed) for seed in SEEDS[fault]]

    assert len({str(run.digest) for run in [pipe("", 0), *runs]}) == len(runs) + 1
    for seed, run in zip(SEEDS[fault], runs, strict=True):
        assert run.applied is not None
        assert (run.applied.fault, run.applied.seed) == (fault, seed)
        assert run.applied.details
        assert all(value.strip() for value in run.applied.details.values())


@pytest.mark.parametrize("fault", LATER_FAULTS)
def test_variant_can_be_repeated_and_undone(
    pipe: Pipe, month: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    seed = SEEDS[fault][-1]
    monkeypatch.setenv("DOCO_HOME", str(tmp_path))
    shutil.copytree(month, tmp_path / "clean")
    before = files(tmp_path / "clean")
    warehouse.restore_landing()
    # What an earlier fault left behind must not mix with this one.
    (tmp_path / "landing/trips/2024-01-05.parquet").write_bytes(b"left over")

    applied = FAULTS[fault].apply(seed)

    assert applied == pipe(fault, seed).applied
    assert files(tmp_path / "landing").keys() == before.keys()
    assert warehouse.load_landing(tmp_path / "warehouse.duckdb") == []
    assert raw_digest(tmp_path / "warehouse.duckdb") == pipe(fault, seed).digest

    FAULTS[fault].revert()

    assert files(tmp_path / "landing") == before
    assert files(tmp_path / "clean") == before


KEY_FORMATS = {
    1: (r"Z{}", 1),
    2: (r"Z{}", 15),
    3: (r"0+{}", 10),
    4: (r"TLC-{}", 1),
    5: (r"{}\.0", 8),
    6: (r"LOC_{}", 1),
}


@pytest.mark.parametrize("seed", SEEDS["F04"])
def test_f04_changes_both_zone_keys(pipe: Pipe, seed: int) -> None:
    run, clean = pipe("F04", seed), pipe("", 0)
    pattern, first = KEY_FORMATS[seed]
    text = {"PULocationID": "VARCHAR", "DOLocationID": "VARCHAR"}

    assert types(run) == types(clean) | text
    assert changes(run, clean) == dict.fromkeys(text, days_from(first))
    for column in text:
        pairs = both(
            run,
            clean,
            f"select distinct a.{column}, b.{column} from a join b using (trip_id) "
            f"where b._batch_date >= '2024-01-{first:02}'",
        )
        assert len(pairs) == 15
        assert [p for p in pairs if not re.fullmatch(pattern.format(p[0]), p[1])] == []
    # The keys still differ from each other, so a fix can bring back the right ones.
    assert rows(run.db_path, "select count(distinct PULocationID) >= 15 from raw.trips") == [
        (True,)
    ]


@pytest.mark.parametrize("seed", SEEDS["F06"])
def test_f06_repeats_busy_zones(pipe: Pipe, seed: int) -> None:
    run, clean = pipe("F06", seed), pipe("", 0)

    assert (changes(run, clean), types(run)) == ({}, types(clean))
    assert types(run, "raw.zones") == types(clean, "raw.zones")
    zones = Counter(rows(run.db_path, "from raw.zones"))
    assert zones.keys() == set(rows(clean.db_path, "from raw.zones"))
    repeated = {zone[0] for zone, copies in zones.items() if copies == 2}
    assert max(zones.values()) == 2
    assert 1 <= len(repeated) <= 3
    assert repeated <= set(BUSY), "the join would count few trips twice, or none"


@pytest.mark.parametrize("seed", SEEDS["F07"])
def test_f07_removes_one_column(pipe: Pipe, seed: int) -> None:
    run, clean = pipe("F07", seed), pipe("", 0)
    column = ("tolls_amount", "trip_distance", "tip_amount")[seed - 1]

    expected = types(clean)
    del expected[column]
    assert types(run) == expected
    assert changes(run, clean) == {}


@pytest.mark.parametrize("seed", SEEDS["F08"])
def test_f08_adds_a_payment_type(pipe: Pipe, seed: int) -> None:
    run, clean = pipe("F08", seed), pipe("", 0)

    changed = changes(run, clean)
    assert (changed.keys(), types(run)) == ({"payment_type"}, types(clean))
    [day] = changed["payment_type"]
    new, cards, share = both(
        run,
        clean,
        f"""
        select list(distinct b.payment_type) filter (a.payment_type != b.payment_type),
               count(*) filter (a.payment_type != b.payment_type and a.payment_type = 1),
               count(*) filter (a.payment_type != b.payment_type) / count(*)
        from a join b using (trip_id) where a._batch_date = '{day}'
        """,
    )[0]
    assert new == [(7, 9, 99)[seed - 1]]
    assert cards > 0, "a guess for the new value would change no card total"
    assert 0.01 < share < 0.06  # 2 to 5% of about 130 trips, however it is rounded


@pytest.mark.parametrize("seed", SEEDS["F09"])
def test_f09_empties_fares_of_one_day(pipe: Pipe, seed: int) -> None:
    run, clean = pipe("F09", seed), pipe("", 0)

    changed = changes(run, clean)
    assert (changed.keys(), types(run)) == ({"fare_amount"}, types(clean))
    [day] = changed["fare_amount"]
    condition = f"from raw.trips where _batch_date = '{day}'"
    [(empty, share)] = rows(
        run.db_path,
        f"select count(*) filter (fare_amount is null), "
        f"count(*) filter (fare_amount is null) / count(*) {condition}",
    )
    assert empty > 0
    assert share == pytest.approx((0.3, 0.5, 0.7)[seed - 1], abs=0.02)
    assert both(
        run,
        clean,
        "select count(*) from a join b using (trip_id) "
        "where b.fare_amount is not null and a.fare_amount != b.fare_amount",
    ) == [(0,)]


@pytest.mark.parametrize("seed", SEEDS["F10"])
def test_f10_sends_every_amount_in_cents(pipe: Pipe, seed: int) -> None:
    run, clean = pipe("F10", seed), pipe("", 0)
    first = (1, 11, 22)[seed - 1]

    assert types(run) == types(clean), "a new type would not be silent"
    assert changes(run, clean) == dict.fromkeys(MONEY, days_from(first))
    wrong = " or ".join(f'abs(b."{name}" - a."{name}" * 100) > 1e-6' for name in MONEY)
    assert both(
        run,
        clean,
        f"select count(*) from a join b using (trip_id) "
        f"where b._batch_date >= '2024-01-{first:02}' and ({wrong})",
    ) == [(0,)]


@pytest.mark.parametrize("seed", SEEDS["F11"])
def test_f11_moves_both_times_to_utc(pipe: Pipe, seed: int) -> None:
    run, clean = pipe("F11", seed), pipe("", 0)
    first = (1, 9, 18)[seed - 1]
    times = {"tpep_pickup_datetime", "tpep_dropoff_datetime"}

    assert types(run) == types(clean)
    assert changes(run, clean) == dict.fromkeys(times, days_from(first))
    for column in times:
        assert both(
            run,
            clean,
            f"select distinct b.{column} - a.{column} from a join b using (trip_id) "
            f"where b._batch_date >= '2024-01-{first:02}'",
        ) == [(timedelta(hours=5),)]


def test_b01_adds_a_column_that_no_model_reads(pipe: Pipe) -> None:
    clean = pipe("", 0)
    models = "".join(path.read_text() for path in PIPELINE_DIR.glob("models/**/*.*")).lower()
    names = set()
    for seed in SEEDS["B01"]:
        run = pipe("B01", seed)
        assert changes(run, clean) == {}
        [name] = types(run).keys() - types(clean).keys()
        assert types(run) == types(clean) | {name: types(run)[name]}
        assert name.lower() not in models
        assert rows(run.db_path, f'select count("{name}") > 0 from raw.trips') == [(True,)]
        names.add(name)

    assert len(names) == 4


RELATIONSHIPS = {
    f"relationships_stg_trips_{side}_zone_id__zone_id__ref_stg_zones_"
    for side in ("pickup", "dropoff")
}
FAILS_AT = {
    "F04": RELATIONSHIPS,
    "F07": {"stg_trips"},
    "F08": {"accepted_values_stg_trips_payment_type__False__0__1__2__3__4__5__6"},
    "F09": {"not_null_stg_trips_fare_amount"},
}


@pytest.mark.parametrize("fault", FAILS_AT)
def test_loud_fault_fails_at_the_named_place(pipe: Pipe, fault: str) -> None:
    kind = "model_error" if fault == "F07" else "test_failure"
    for seed in SEEDS[fault]:
        out = pipe(fault, seed).out
        assert {failure.node for failure in out.failures} == FAILS_AT[fault], seed
        incident = judge(out, pipe("", 0))
        assert incident is not None
        assert incident.failure_kind == kind


@pytest.mark.parametrize(
    ("fault", "node", "words"),
    [
        ("F06", "fct_daily_revenue", r"trip_count"),
        ("F10", "raw.trips", r"median_fare"),
        ("F11", "raw.trips", r"\+5\b"),
    ],
    ids=["F06", "F10", "F11"],
)
def test_silent_fault_passes_every_test_and_is_detected(
    pipe: Pipe, fault: str, node: str, words: str
) -> None:
    for seed in SEEDS[fault]:
        out = pipe(fault, seed).out
        assert out.failures == [], "it is loud"
        incident = judge(out, pipe("", 0))
        assert incident is not None, seed
        assert (incident.failure_kind, incident.failed_node) == ("silent_drift", node), seed
        assert re.search(words, incident.error_text), incident.error_text


def test_fanout_text_has_the_real_totals(pipe: Pipe) -> None:
    run, clean = pipe("F06", 1), pipe("", 0)
    count = "select sum(trip_count)::int from main.fct_daily_revenue"
    [(expected,)], [(found,)] = rows(clean.db_path, count), rows(run.db_path, count)
    assert found > expected

    incident = judge(run.out, clean)

    assert incident is not None
    assert {expected, found} <= numbers(incident.error_text)


def test_new_column_is_healthy(pipe: Pipe) -> None:
    for seed in SEEDS["B01"]:
        out = pipe("B01", seed).out
        assert out.failures == []
        assert judge(out, pipe("", 0)) is None, seed


# F05 and F12 go away by themselves. Tests replace the waits, which are too long for them.


def wait_for(ready: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 10
    while not ready():
        assert time.monotonic() < deadline, "it never went away"
        time.sleep(0.02)


def apply_in_a_command(fault: str) -> FaultApplied:
    """Apply it in a process that ends, as `doco inject` does. Whoever reads its output waits for
    everything that still holds the pipe."""
    script = (
        "import sys; from pipelinedoco import faults; faults.WAIT_SECONDS = (1.5, 1.5, 1.5); "
        "print(faults.FAULTS[sys.argv[1]].apply(1).model_dump_json())"
    )
    process = subprocess.run(
        [sys.executable, "-c", script, fault],
        env=dict(os.environ),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert process.returncode == 0, process.stderr
    return FaultApplied.model_validate_json(process.stdout)


def judge_failures(*failures: NodeResult) -> Incident:
    now = datetime.now(UTC)
    run = Run(id="run-2", target="duckdb", started_at=now, finished_at=now, git_sha="abc123")
    incident = detect(RunOutput(run=run, snapshots=[], metrics=[], failures=list(failures)), None)
    assert incident is not None
    return incident


def test_waits_fit_the_retries() -> None:
    """The retries come after 10 and 30 seconds, so some need the second one."""
    assert tuple(faults.WAIT_SECONDS) == (8, 20, 12)


@pytest.mark.parametrize("fault", ["F05", "F12"])
def test_passing_fault_differs_by_seed(
    doco_home: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    monkeypatch.setattr(faults, "WAIT_SECONDS", (0.01, 0.02, 0.03))

    first, second = ([FAULTS[fault].apply(seed) for seed in SEEDS[fault]] for _ in range(2))

    assert first == second
    assert [(a.fault, a.seed) for a in first] == [(fault, seed) for seed in SEEDS[fault]]
    assert [a.details["seconds"] for a in first] == ["0.01", "0.02", "0.03"]


def test_late_file_arrives_by_itself(doco_home: Path) -> None:
    clean = files(doco_home / "clean")
    (doco_home / "landing/zones/zones.parquet").write_bytes(b"left over")
    db_path = doco_home / "warehouse.duckdb"

    applied = apply_in_a_command("F05")

    late = f"trips/{applied.details['batch_date']}.parquet"
    now = files(doco_home / "landing")
    assert late not in now
    assert {name: now.get(name) for name in clean.keys() - {late}} == {
        name: data for name, data in clean.items() if name != late
    }
    failures = warehouse.load_landing(db_path)
    incident = judge_failures(*failures)
    assert (incident.failure_kind, incident.failed_node) == ("source_missing", "raw.trips")
    assert applied.details["batch_date"] in incident.error_text

    wait_for((doco_home / "landing" / late).exists)

    assert files(doco_home / "landing") == clean
    assert warehouse.load_landing(db_path) == []


@pytest.mark.parametrize("newer", ["revert", "F01", "F05"])
def test_old_timer_cannot_touch_new_landing(
    broken: Break, doco_home: Path, monkeypatch: pytest.MonkeyPatch, newer: str
) -> None:
    monkeypatch.setattr(faults, "WAIT_SECONDS", (0.5, 0.5, 0.5))
    late = f"trips/{FAULTS['F05'].apply(1).details['batch_date']}.parquet"
    clean = files(doco_home / "clean")

    if newer == "revert":
        FAULTS["F05"].revert()
    else:
        monkeypatch.setattr(faults, "WAIT_SECONDS", (3, 3, 3))
        FAULTS[newer].apply(1)
    time.sleep(0.9)

    if newer == "revert":
        assert files(doco_home / "landing") == clean
    elif newer == "F01":
        assert read(doco_home / "landing") == broken("F01", 1).tables
    else:  # the same file is late again, and its own timer still runs
        assert late not in files(doco_home / "landing")


def test_lock_goes_away_by_itself(doco_home: Path) -> None:
    clean = files(doco_home / "clean")
    (doco_home / "landing/zones/zones.parquet").write_bytes(b"left over")
    db_path = doco_home / "warehouse.duckdb"
    execute = "create schema raw; create table raw.trips as select 1 as old"
    with duckdb.connect(str(db_path)) as con:
        con.execute(execute)

    apply_in_a_command("F12")

    assert files(doco_home / "landing") == clean
    failures = warehouse.load_landing(db_path)
    incident = judge_failures(*failures)
    assert (incident.failure_kind, incident.failed_node) == ("infrastructure", "warehouse")

    wait_for(lambda: warehouse.load_landing(db_path) == [])

    assert rows(db_path, "select count(*) from raw.trips") == [(744,)]
    FAULTS["F12"].revert()
    assert files(doco_home / "landing") == clean
