"""Shared data for the pipeline tests: a small clean month, and one dbt build of it."""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

import duckdb
import pytest

if TYPE_CHECKING:
    from pipelinedoco.core.contracts import NodeResult

PIPELINE_DIR = Path(__file__).parents[1] / "pipeline"
FAKE_SECRET = "fake-secret-7f3a91"

# One trip per hour, 24 a day, in the names and types of the real file.
# Two decimals everywhere, values differ by column, and a few refunds are negative as in real data.
TRIPS_SQL = """
create table trips as
with hours as (
    select
        n,
        timestamp '2024-01-01 00:05:00' + n * interval 1 hour as pickup,
        n % 24 as hour,
        n // 24 as day,
        if(n % 100 = 3, -1, 1) as sign
    from range(31 * 24) t(n)
), amounts as (
    select
        *,
        sign * (1000 + 50 * hour + day) as fare,
        sign * (n % 5) * 75 as tip,
        sign * if(n % 12 = 0, 694, 0) as tolls
    from hours
)
select
    (1 + n % 2)::integer as "VendorID",
    pickup as tpep_pickup_datetime,
    pickup + interval 15 minute as tpep_dropoff_datetime,
    (1 + n % 4)::bigint as passenger_count,
    (100 + n % 900) / 100.0::double as trip_distance,
    1::bigint as "RatecodeID",
    'N' as store_and_fwd_flag,
    ([4, 132, 236, 264, 265])[1 + n % 5]::integer as "PULocationID",
    ([4, 132, 236, 264, 265])[1 + n % 3]::integer as "DOLocationID",
    (n % 5)::bigint as payment_type,
    fare / 100.0::double as fare_amount,
    1.0::double as extra,
    0.5::double as mta_tax,
    tip / 100.0::double as tip_amount,
    tolls / 100.0::double as tolls_amount,
    1.0::double as improvement_surcharge,
    (fare + tip + tolls + 500) / 100.0::double as total_amount,
    2.5::double as congestion_surcharge,
    0.0::double as "Airport_fee",
    md5('2024-01:' || n) as trip_id
from amounts
"""

ZONES_SQL = """
create table zones as
select * from (values
    (4::bigint, 'Manhattan', 'Alphabet City', 'Yellow Zone'),
    (132, 'Queens', 'JFK Airport', 'Airports'),
    (236, 'Manhattan', 'Upper East Side North', 'Yellow Zone'),
    (264, 'Unknown', 'N/A', 'N/A'),
    (265, 'N/A', 'Outside of NYC', 'N/A')
) z("LocationID", "Borough", "Zone", "service_zone")
"""


class CleanBuild(NamedTuple):
    db_path: Path
    load_failures: list[NodeResult]
    build_failures: list[NodeResult]


@pytest.fixture(scope="session")
def synthetic_clean(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A clean/ folder with 31 daily files and 5 zones. Read-only: copy it before use."""
    clean = tmp_path_factory.mktemp("synthetic") / "clean"
    (clean / "trips").mkdir(parents=True)
    (clean / "zones").mkdir()
    with duckdb.connect() as con:
        con.execute(TRIPS_SQL)
        con.execute(ZONES_SQL)
        for day in range(1, 32):
            name = f"2024-01-{day:02}"
            con.execute(
                f"copy (from trips where tpep_pickup_datetime::date = '{name}' order by trip_id) "
                f"to '{clean / 'trips' / name}.parquet' (format parquet)"
            )
        con.execute(f"copy zones to '{clean / 'zones' / 'zones.parquet'}' (format parquet)")
    return clean


@pytest.fixture
def doco_home(synthetic_clean: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A private DOCO_HOME with clean/ and landing/ in place, and no warehouse yet."""
    from pipelinedoco.adapters import warehouse

    monkeypatch.setenv("DOCO_HOME", str(tmp_path))
    shutil.copytree(synthetic_clean, tmp_path / "clean")
    warehouse.restore_landing()
    return tmp_path


@pytest.fixture
def secret_pid() -> Iterator[int]:
    """A process that was started with a secret, as `doco` is: /proc/<pid>/environ shows it."""
    process = subprocess.Popen(
        ["cat"], stdin=subprocess.PIPE, env={"FAKE_API_KEY": FAKE_SECRET, "PATH": os.defpath}
    )
    try:
        yield process.pid
    finally:
        process.communicate(timeout=10)


@pytest.fixture(scope="session")
def clean_build(synthetic_clean: Path, tmp_path_factory: pytest.TempPathFactory) -> CleanBuild:
    """One real dbt build of the clean data. Read-only: copy db_path before changing it."""
    from pipelinedoco.adapters import dbt, warehouse

    home = tmp_path_factory.mktemp("clean_build")
    db_path = home / "warehouse.duckdb"
    shutil.copytree(synthetic_clean, home / "clean")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("DOCO_HOME", str(home))
        warehouse.restore_landing()
        load_failures = warehouse.load_landing(db_path)
        build_failures = dbt.build(PIPELINE_DIR, db_path, home / "dbt")
    return CleanBuild(db_path, load_failures, build_failures)
