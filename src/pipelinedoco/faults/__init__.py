"""Known ways to break the landing files. The same seed always breaks them the same way."""

import os
import subprocess
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from uuid import uuid4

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

# Example of zone 132 -> the SQL that writes a zone ID that way, and the first day that has it.
KEY_FORMATS = [
    ("Z132", "'Z' || {column}", 1),
    ("Z132", "'Z' || {column}", 15),
    ("0132", "lpad({column}::varchar, 4, '0')", 10),
    ("TLC-132", "'TLC-' || {column}", 1),
    ("132.0", "{column} || '.0'", 8),
    ("LOC_132", "'LOC_' || {column}", 1),
]
# The 12 zones with the most pickups, busiest first.
BUSY_ZONES = [132, 237, 236, 161, 162, 230, 186, 142, 138, 239, 163, 170]
DROPPED = ["tolls_amount", "trip_distance", "tip_amount"]
PAYMENT_TYPES = [(7, 2), (9, 3), (99, 5)]  # new value, percent of the day's trips
MONEY = [
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]
NEW_COLUMNS = [
    ("cbd_congestion_fee", "0.75::double"),
    ("vehicle_year", "2019"),
    ("request_source", "'street_hail'"),
    ("shared_ride_flag", "'N'"),
]

WAIT_SECONDS = (8, 20, 12)  # the retries come after 10 and 30 seconds
DELIVER_LATE = 'exec >/dev/null; sleep "$1"; mv "$2" "$3"'
# It waits for an older lock to go away. The alarm ends it in any case.
HOLD_LOCK = """
import fcntl, os, signal, sys, time
signal.alarm(60)
with open(sys.argv[1], "ab") as warehouse:
    fcntl.lockf(warehouse, fcntl.LOCK_EX)
    print("locked", flush=True)
    os.close(1)  # sys.stdout.close() would keep the pipe open, and the caller waiting
    time.sleep(float(sys.argv[2]))
"""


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


def _pick[T](seed: int, variants: list[T]) -> T:
    return variants[(seed - 1) % len(variants)]


def _day(seed: int) -> date:
    return warehouse.BATCH_DAYS[seed * 7 % len(warehouse.BATCH_DAYS)]


def _trips(day: date) -> Path:
    return warehouse.doco_home() / "landing" / "trips" / f"{day}.parquet"


def _rewrite(paths: Iterable[Path], change: Callable[[DuckDBPyRelation], DuckDBPyRelation]) -> None:
    with duckdb.connect() as con:
        for path in paths:
            part = path.with_name(path.name + ".part")
            change(con.read_parquet(str(path))).write_parquet(str(part))
            os.replace(part, path)


def _project(columns: str, first_day: int = 1) -> None:
    """Rewrite the trips of every day from this one on as `select <columns>`."""
    _rewrite(map(_trips, warehouse.BATCH_DAYS[first_day - 1 :]), lambda t: t.project(columns))


def _rename_column(seed: int) -> dict[str, str]:
    old, new = _pick(seed, RENAMES)
    _project(f"* rename ({old} as {new})")
    return {"column": old, "new_name": new}


def _number_to_text(seed: int) -> dict[str, str]:
    column, example = _pick(seed, TYPE_CHANGES)
    text = TEXT_FORMATS[example].format(value=f"{column}::decimal(12, 2)")
    _project(f"* replace ({text} as {column})")
    return {"column": column, "format": example}


def _duplicate_rows(seed: int) -> dict[str, str]:
    day = _day(seed)
    percent = _pick(seed, [10, 20, 30])
    details = {"batch_date": str(day)}

    def append_copies(trips: DuckDBPyRelation) -> DuckDBPyRelation:
        count = max(1, len(trips) * percent // 100)
        details["rows"] = str(count)
        return trips.union(trips.order(f"md5(trip_id || '{seed}')").limit(count))

    _rewrite([_trips(day)], append_copies)
    return details


def _change_keys(seed: int) -> dict[str, str]:
    example, text, first_day = _pick(seed, KEY_FORMATS)
    keys = ", ".join(
        f"{text.format(column=key)} as {key}" for key in ("PULocationID", "DOLocationID")
    )
    _project(f"* replace ({keys})", first_day)
    return {"format": example, "first_day": str(first_day)}


def _detach(*command: str) -> str:
    """Start a process that outlives this one. Returns what it prints until it closes stdout."""
    return subprocess.run(  # noqa: S603 - callers fix the command, and pass only paths and waits
        ["/bin/sh", "-c", '"$@" &', "sh", *command],
        env={"PATH": os.defpath},  # no secrets
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        text=True,
        timeout=90,
    ).stdout


def _deliver_late(seed: int) -> dict[str, str]:
    day, wait = _day(seed), str(_pick(seed, list(WAIT_SECONDS)))
    path = _trips(day)
    # A folder of its own, deleted with the landing files: an old timer then finds nothing to move.
    late = warehouse.doco_home() / "landing" / "late" / str(uuid4())
    late.mkdir(parents=True)
    hidden = path.rename(late / path.name)
    _detach("/bin/sh", "-c", DELIVER_LATE, "sh", wait, str(hidden), str(path))
    return {"batch_date": str(day), "seconds": wait}


def _repeat_zones(seed: int) -> dict[str, str]:
    repeated = ", ".join(map(str, BUSY_ZONES[(seed - 1) % 4 :: 4][: _pick(seed, [1, 2, 3])]))
    _rewrite(
        [warehouse.doco_home() / "landing" / "zones" / "zones.parquet"],
        lambda zones: zones.union(zones.filter(f"LocationID in ({repeated})")),
    )
    return {"zones": repeated}


def _drop_column(seed: int) -> dict[str, str]:
    column = _pick(seed, DROPPED)
    _project(f"* exclude ({column})")
    return {"column": column}


def _replace_some(seed: int, column: str, value: str, percent: int) -> dict[str, str]:
    """Give this share of one day's trips another value."""
    day = _day(seed)
    rank = f"row_number() over (order by md5(trip_id || '{seed}'))"
    chosen = f"{rank} <= count(*) over () * {percent} / 100"
    _rewrite(
        [_trips(day)],
        lambda trips: trips.project(f"* replace (if({chosen}, {value}, {column}) as {column})"),
    )
    return {"batch_date": str(day), "column": column, "value": value, "percent": str(percent)}


def _new_payment_type(seed: int) -> dict[str, str]:
    value, percent = _pick(seed, PAYMENT_TYPES)
    return _replace_some(seed, "payment_type", str(value), percent)


def _empty_fares(seed: int) -> dict[str, str]:
    return _replace_some(seed, "fare_amount", "null", _pick(seed, [30, 50, 70]))


def _dollars_to_cents(seed: int) -> dict[str, str]:
    first_day = _pick(seed, [1, 11, 22])
    _project(f"* replace ({', '.join(f'{name} * 100 as {name}' for name in MONEY)})", first_day)
    return {"first_day": str(first_day)}


def _local_time_to_utc(seed: int) -> dict[str, str]:
    first_day = _pick(seed, [1, 9, 18])
    times = ("tpep_pickup_datetime", "tpep_dropoff_datetime")
    moved = ", ".join(f"{name} + interval 5 hour as {name}" for name in times)
    _project(f"* replace ({moved})", first_day)
    return {"first_day": str(first_day), "hours": "5"}


def _lock_warehouse(seed: int) -> dict[str, str]:
    db_path = warehouse.doco_home() / "warehouse.duckdb"
    if not db_path.exists():  # DuckDB does not open the empty file that the lock would create
        duckdb.connect(str(db_path)).close()
    wait = str(_pick(seed, list(WAIT_SECONDS)))
    if not _detach(sys.executable, "-I", "-c", HOLD_LOCK, str(db_path), wait):
        raise OSError("Cannot lock the warehouse, another program is using it")
    return {"seconds": wait}


def _add_column(seed: int) -> dict[str, str]:
    name, value = _pick(seed, NEW_COLUMNS)
    _project(f"*, {value} as {name}")
    return {"column": name}


FAULTS: dict[str, Fault] = {
    "F01": LandingFault("F01", _rename_column),
    "F02": LandingFault("F02", _number_to_text),
    "F03": LandingFault("F03", _duplicate_rows),
    "F04": LandingFault("F04", _change_keys),
    "F05": LandingFault("F05", _deliver_late),
    "F06": LandingFault("F06", _repeat_zones),
    "F07": LandingFault("F07", _drop_column),
    "F08": LandingFault("F08", _new_payment_type),
    "F09": LandingFault("F09", _empty_fares),
    "F10": LandingFault("F10", _dollars_to_cents),
    "F11": LandingFault("F11", _local_time_to_utc),
    "F12": LandingFault("F12", _lock_warehouse),
    "B01": LandingFault("B01", _add_column),
}
