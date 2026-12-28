"""F01 to F03 change the landing files in a known way, and can be undone."""

from __future__ import annotations

import re
import shutil
from collections import Counter
from collections.abc import Callable
from functools import cache
from pathlib import Path
from typing import Any, NamedTuple

import duckdb
import pytest
from conftest import PIPELINE_DIR
from test_pipeline import files

from pipelinedoco.adapters import warehouse
from pipelinedoco.core.contracts import FaultApplied
from pipelinedoco.faults import FAULTS

FAULT_IDS = ("F01", "F02", "F03")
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


@pytest.mark.parametrize("seed", [0, -1])
@pytest.mark.parametrize("fault", FAULT_IDS)
def test_seed_below_1_is_rejected(doco_home: Path, fault: str, seed: int) -> None:
    before = files(doco_home)

    with pytest.raises(ValueError):
        FAULTS[fault].apply(seed)

    assert files(doco_home) == before
