"""The landing files and the local DuckDB warehouse."""

import hashlib
import os
import re
import shutil
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path
from threading import Timer
from typing import Any

import duckdb

from pipelinedoco.core.contracts import Metric, NodeResult, SchemaSnapshot
from pipelinedoco.core.policies.sql import select_error

REPO = Path(__file__).parents[3]
DATA = REPO / "data"
TRIPS_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

BATCH_DAYS = [date(2024, 1, 1) + timedelta(days=n) for n in range(31)]
RELATIONS = ("trips", "zones")
MARTS = ("dim_zones", "fct_daily_revenue", "fct_zone_demand")
NUMBER = re.compile(r"U?(TINY|SMALL|BIG|HUGE)?INT(EGER)?|FLOAT|DOUBLE|DECIMAL\(.*\)")


def doco_home() -> Path:
    return Path(os.environ.get("DOCO_HOME") or REPO / ".doco")


def _landing() -> Path:
    landing = doco_home() / "landing"
    if not landing.is_dir():
        raise FileNotFoundError("No landing files: run `doco reset` first")
    return landing


def _cached(url: str) -> str:
    """Path of the file in data/, downloaded only when it is not there yet."""
    path = DATA / url.rsplit("/", 1)[1]
    if not path.exists():
        DATA.mkdir(exist_ok=True)
        part = path.with_name(path.name + ".part")
        with (
            urllib.request.urlopen(url, timeout=30) as response,  # noqa: S310 - fixed https URL
            part.open("wb") as file,
        ):
            shutil.copyfileobj(response, file)
            expected = response.headers["Content-Length"]
        if str(part.stat().st_size) != expected:
            raise OSError(f"Download of {url} is incomplete, try again")
        os.replace(part, path)
    return str(path)


def prepare_clean() -> None:
    """Sample 100,000 January trips into one file per day. Does nothing if clean/ exists."""
    clean = doco_home() / "clean"
    if clean.exists():
        return
    trips, zones = _cached(TRIPS_URL), _cached(ZONES_URL)
    building = clean.with_name("clean.tmp")
    if building.exists():
        shutil.rmtree(building)
    for relation in RELATIONS:
        (building / relation).mkdir(parents=True)
    spill = building / "spill"
    with duckdb.connect(config={"memory_limit": "1GB", "temp_directory": str(spill)}) as con:
        # Choose row numbers first: sorting whole rows would not fit in the memory limit.
        con.execute(
            """
            create table chosen as
            select file_row_number as n
            from read_parquet(?, file_row_number = true)
            where tpep_pickup_datetime >= '2024-01-01' and tpep_pickup_datetime < '2024-02-01'
            order by md5('42:' || file_row_number)
            limit 100000
            """,
            [trips],
        )
        con.execute(
            """
            create table sample as
            select t.* exclude (file_row_number), md5('2024-01:' || t.file_row_number) as trip_id
            from read_parquet(?, file_row_number = true) t
            join chosen on chosen.n = t.file_row_number
            """,
            [trips],
        )
        for day in BATCH_DAYS:
            con.sql(
                "from sample where tpep_pickup_datetime::date = ? order by trip_id", params=[day]
            ).write_parquet(str(building / "trips" / f"{day}.parquet"))
        con.sql("from read_csv(?)", params=[zones]).write_parquet(
            str(building / "zones" / "zones.parquet")
        )
    shutil.rmtree(spill, ignore_errors=True)
    building.rename(clean)


def restore_landing() -> None:
    clean, landing = doco_home() / "clean", doco_home() / "landing"
    if not clean.is_dir():
        raise FileNotFoundError("No clean files: run `doco reset` first")
    if landing.exists():
        shutil.rmtree(landing)
    shutil.copytree(clean, landing)


def landing_schemas(run_id: str) -> list[SchemaSnapshot]:
    """Columns of the landing files. Reads no warehouse, so it works while that is locked."""
    snapshots = []
    with duckdb.connect() as con:
        for relation in RELATIONS:
            files = str(_landing() / relation / "*.parquet")
            try:
                described = con.execute(
                    "describe from read_parquet(?, union_by_name = true)", [files]
                ).fetchall()
            except duckdb.Error:
                continue  # Missing or unreadable files: load_landing reports the reason.
            columns = {name: kind for name, kind, *_ in described}
            snapshots.append(
                SchemaSnapshot(run_id=run_id, relation=f"raw.{relation}", columns=columns)
            )
    return snapshots


def load_landing(db_path: Path) -> list[NodeResult]:
    """Replace the raw tables with the landing files. Returns the failure, or [] when loaded."""
    landing = _landing()
    names = [f"{day}.parquet" for day in BATCH_DAYS]
    missing = [name for name in names if not (landing / "trips" / name).exists()]
    if missing:
        message = f"Daily file {', '.join(missing)} has not arrived in landing/trips"
        return [NodeResult(node="raw.trips", kind="load", message=message)]
    node = "warehouse"
    try:
        with duckdb.connect(str(db_path)) as con:
            con.begin()
            con.execute("create schema if not exists raw")
            node = "raw.trips"
            con.execute(
                """
                create or replace table raw.trips as
                select * exclude (filename), parse_filename(filename, true)::date as _batch_date
                from read_parquet(?, union_by_name = true, filename = true)
                """,
                [str(landing / "trips" / "*.parquet")],
            )
            node = "raw.zones"
            con.execute(
                "create or replace table raw.zones as from read_parquet(?, union_by_name = true)",
                [str(landing / "zones" / "*.parquet")],
            )
            node = "warehouse"
            con.commit()
    except duckdb.Error as exc:
        return [NodeResult(node=node, kind="load", message=str(exc))]
    return []


def collect_metrics(db_path: Path, run_id: str) -> list[Metric]:
    """Daily numbers of a run without failures."""
    with duckdb.connect(str(db_path), read_only=True) as con:
        fare_type = con.execute(
            """
            select data_type from duckdb_columns()
            where schema_name = 'raw' and table_name = 'trips' and column_name = 'fare_amount'
            """
        ).fetchone()
        rows = con.execute(
            """
            select 'raw.trips', 'trip_count', batch_date, count(*)
            from (select min(_batch_date) as batch_date from raw.trips group by trip_id)
            group by batch_date
            union all
            select 'fct_daily_revenue', metric, trip_date::date, value
            from (
                select trip_date,
                       columns(['trip_count', 'card_trip_count', 'fare_total', 'tip_total',
                                'tolls_total', 'revenue_total', 'distance_total'])::double
                from main.fct_daily_revenue
            ) unpivot (value for metric in (* exclude (trip_date)))
            union all
            -- The casts keep a checksum the same when only a column's type changes.
            select 'fct_zone_demand', 'checksum', trip_date::date,
                   sum(hash(trip_date::date, zone_id::varchar, borough::varchar,
                            zone_name::varchar, trip_count::bigint,
                            fare_total::decimal(12, 2)) % 1000000007)
            from main.fct_zone_demand
            group by trip_date::date
            union all
            select 'dim_zones', 'checksum', null,
                   sum(hash(zone_id::varchar, borough::varchar, zone_name::varchar,
                            service_zone::varchar) % 1000000007)
            from main.dim_zones
            union all
            -- The daily numbers skip empty values and the time of day, these two do not.
            -- Hashes, because a sum of plain dates is too large to show a small change in one row.
            select model, metric, null, value
            from (
                select 'fct_daily_revenue' as model, count(*)::double as row_count,
                       coalesce(sum(hash(trip_date::timestamp) % 1000000007), 0)::double as date_sum
                from main.fct_daily_revenue
                union all
                select 'fct_zone_demand', count(*),
                       coalesce(sum(hash(trip_date::timestamp) % 1000000007), 0)
                from main.fct_zone_demand
                union all
                select 'dim_zones', count(*), null
                from main.dim_zones
            ) unpivot (value for metric in (row_count, date_sum))
            union all
            select 'stg_zones', unnest(['row_count', 'distinct_zone_id']), null,
                   unnest([count(*), count(distinct zone_id)])
            from main.stg_zones
            union all
            select 'stg_trips', 'median_fare', pickup_date, median(fare_amount)
            from main.stg_trips
            group by pickup_date
            union all
            select 'stg_trips', format('hour_share_{:02d}', hour), pickup_date,
                   count(*) filter (pickup_hour = hour) / count(*)
            from main.stg_trips cross join range(24) hours(hour)
            group by pickup_date, hour
            union all
            -- No mart uses the dropoff columns, so no other number shows a change in them.
            select 'stg_trips', 'checksum', pickup_date::date,
                   sum(hash(trip_id::varchar, pickup_at::timestamp, dropoff_at::timestamp,
                            pickup_date::timestamp, pickup_hour::bigint, pickup_zone_id::varchar,
                            dropoff_zone_id::varchar, payment_type::bigint,
                            trip_distance::decimal(10, 2), fare_amount::decimal(12, 2),
                            tip_amount::decimal(12, 2), tolls_amount::decimal(12, 2),
                            total_amount::decimal(12, 2)) % 1000000007)
            from main.stg_trips
            group by pickup_date::date
            union all
            select table_name, 'column_count', null, count(*)
            from duckdb_columns()
            where schema_name = 'main'
              and table_name in ('stg_trips', 'stg_zones', 'int_trips_enriched',
                                 'dim_zones', 'fct_daily_revenue', 'fct_zone_demand')
            group by table_name
            """
        ).fetchall()
        # The source can rename this column or send text, and the models can still be right.
        if fare_type and fare_type[0] != "VARCHAR":
            rows += con.execute(
                """
                select 'raw.trips', 'fare_total', batch_date, sum(fare)
                from (
                    select min(_batch_date) as batch_date,
                           any_value(fare_amount::decimal(12, 2)) as fare
                    from raw.trips
                    group by trip_id
                )
                group by batch_date
                """
            ).fetchall()
    return [
        Metric(run_id=run_id, model=model, metric=metric, batch_date=day, value=float(value))
        for model, metric, day, value in rows
    ]


def mart_digests(db_path: Path) -> dict[str, str]:
    """A checksum per mart that changes with any value, row or column, but not with a type."""
    digests = {}
    with readonly_connection(db_path) as con:
        for mart in MARTS:
            table = con.table(f"main.{mart}")
            kinds = dict(zip(table.columns, map(str, table.types), strict=True))
            names = sorted(kinds)
            cells = ", ".join(_as_text(name, kinds[name]) for name in names)
            rows = table.project(cells).order("all").fetchall()
            content = repr((names, rows))
            digests[mart] = hashlib.sha256(content.encode()).hexdigest()
    return digests


def _as_text(name: str, kind: str) -> str:
    """SQL that gives the same text for the same value in another type."""
    column = '"' + name.replace('"', '""') + '"'
    if NUMBER.fullmatch(kind):
        # 4.000000 becomes 4, so that a zone_id stays equal as a number and as text.
        return f"rtrim(rtrim({column}::decimal(38, 6)::varchar, '0'), '.')"
    if kind.startswith(("DATE", "TIMESTAMP")):
        return f"{column}::timestamp::varchar"
    return f"{column}::varchar"


@contextmanager
def readonly_connection(db_path: Path | None = None) -> Iterator[duckdb.DuckDBPyConnection]:
    """The warehouse without a way to change it, or to reach files, the network or extensions."""
    with duckdb.connect(
        str(db_path or doco_home() / "warehouse.duckdb"),
        read_only=True,
        config={
            "enable_external_access": False,
            "lock_configuration": True,
            "memory_limit": "512MB",
            "threads": 2,
        },
    ) as con:
        yield con


def _fetch(
    con: duckdb.DuckDBPyConnection, sql: str, limit: int, timeout_s: float
) -> list[tuple[Any, ...]]:
    timer = Timer(timeout_s, con.interrupt)
    timer.start()
    try:
        return con.execute(sql).fetchmany(limit)
    finally:
        timer.cancel()


def first_rows(db_path: Path, sql: str) -> str:
    """A short sample of what the query returns, or "" when it cannot run."""
    try:
        with readonly_connection(db_path) as con:
            rows = _fetch(con, sql, limit=5, timeout_s=10)
    except duckdb.Error:
        return ""
    text = "\n".join(", ".join(str(cell)[:40] for cell in row) for row in rows)
    return text.replace("\0", "")[:600]  # Postgres cannot store NUL


def readonly_query(
    sql: str, limit: int = 50, timeout_s: float = 10
) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Column names and the first rows of one SELECT."""
    if reason := select_error(sql):
        raise ValueError(reason)
    with readonly_connection() as con:
        rows = _fetch(con, sql, limit, timeout_s)
        return [name for name, *_ in con.description or []], rows
