"""Known ways to break the landing files. The same seed always breaks them the same way."""

import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

import duckdb
from duckdb import DuckDBPyRelation

from pipelinedoco.adapters import warehouse
from pipelinedoco.core.contracts import Fault, FaultApplied

RENAMES = [
    ("fare_amount", "fare_amt"),
    ("tpep_pickup_datetime", "pickup_datetime"),
    ("PULocationID", "pickup_location_id"),
    ("total_amount", "total_amt"),
    ("payment_type", "payment_code"),
    ("trip_distance", "distance_miles"),
]

# Example of the text -> SQL that writes a decimal that way.
TEXT_FORMATS = {
    "$12.50": "if({value} < 0, '-', '') || '$' || abs({value})",
    "USD 12.50": "'USD ' || {value}",
    "1.72 mi": "{value} || ' mi'",
}
TYPE_CHANGES = [
    ("fare_amount", "$12.50"),
    ("total_amount", "USD 12.50"),
    ("trip_distance", "1.72 mi"),
    ("tip_amount", "$12.50"),
    ("tolls_amount", "USD 12.50"),
    ("fare_amount", "USD 12.50"),
]


@dataclass
class LandingFault:
    id: str
    change: Callable[[int], dict[str, str]]  # seed -> what it changed

    def apply(self, seed: int) -> FaultApplied:
        """Break clean landing files, so an earlier fault never mixes with this one."""
        if seed < 1:
            raise ValueError(f"The seed must be 1 or more, not {seed}")
        warehouse.restore_landing()
        return FaultApplied(fault=self.id, seed=seed, details=self.change(seed))

    def revert(self) -> None:
        warehouse.restore_landing()


def _rewrite(days: list[date], change: Callable[[DuckDBPyRelation], DuckDBPyRelation]) -> None:
    with duckdb.connect() as con:
        for day in days:
            path = warehouse.doco_home() / "landing" / "trips" / f"{day}.parquet"
            part = path.with_name(path.name + ".part")
            change(con.read_parquet(str(path))).write_parquet(str(part))
            os.replace(part, path)


def _rename_column(seed: int) -> dict[str, str]:
    old, new = RENAMES[(seed - 1) % len(RENAMES)]
    _rewrite(warehouse.BATCH_DAYS, lambda trips: trips.project(f"* rename ({old} as {new})"))
    return {"column": old, "new_name": new}


def _number_to_text(seed: int) -> dict[str, str]:
    column, example = TYPE_CHANGES[(seed - 1) % len(TYPE_CHANGES)]
    text = TEXT_FORMATS[example].format(value=f"{column}::decimal(12, 2)")
    _rewrite(warehouse.BATCH_DAYS, lambda trips: trips.project(f"* replace ({text} as {column})"))
    return {"column": column, "format": example}


def _duplicate_rows(seed: int) -> dict[str, str]:
    day = warehouse.BATCH_DAYS[seed * 7 % len(warehouse.BATCH_DAYS)]
    percent = (10, 20, 30)[(seed - 1) % 3]
    details = {"batch_date": str(day)}

    def append_copies(trips: DuckDBPyRelation) -> DuckDBPyRelation:
        count = max(1, len(trips) * percent // 100)
        details["rows"] = str(count)
        return trips.union(trips.order(f"md5(trip_id || '{seed}')").limit(count))

    _rewrite([day], append_copies)
    return details


FAULTS: dict[str, Fault] = {
    "F01": LandingFault("F01", _rename_column),
    "F02": LandingFault("F02", _number_to_text),
    "F03": LandingFault("F03", _duplicate_rows),
}
