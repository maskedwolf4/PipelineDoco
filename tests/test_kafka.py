"""The replayed stream: landing files to messages and back, with and without a real broker."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import duckdb
import pytest
from confluent_kafka.admin import AdminClient
from conftest import PIPELINE_DIR, CleanBuild

from pipelinedoco.adapters import dbt, kafka, warehouse

DAY = date(2024, 1, 1)
# Values that a careless trip through JSON would change.
AWKWARD_SQL = """
select * from (values
    (9007199254740993::bigint, 0.1::double + 0.2::double, 12.50::decimal(12, 2),
     timestamp '2024-01-01 00:05:00.123456', date '2024-01-01', true, 'a "b" ü' || chr(10), 1),
    (null, null, null, null, null, null, null, null),
    (-1, '-0.0'::double, -0.01, timestamp '2024-01-01 23:59:59', date '2024-01-31', false, '', 2),
    (0, 1e300, 1234567890.99, timestamp '2024-01-01 12:00:00', date '2023-12-31', true, 'null', 3)
) t("z last", amount, "ex""act", "at", "on", flag, note, "Airport_fee")
"""


def content(path: Path) -> tuple[list[str], list[str], str]:
    """Names, types and rows, all in the order of the file. As text, so that -0.0 is not 0.0."""
    with duckdb.connect() as con:
        table = con.read_parquet(str(path))
        return table.columns, [str(kind) for kind in table.types], repr(table.fetchall())


def day_message(**changes: object) -> bytes:
    first = {"batch_date": "2024-01-01", "trips": 1, "columns": [["fare_amount", "DOUBLE"]]}
    return json.dumps(first | changes).encode()


def topics() -> set[str]:
    admin = AdminClient({"bootstrap.servers": kafka.BROKER})
    return {name for name in admin.list_topics(timeout=10).topics if name.startswith("doco-")}


def test_every_value_survives_the_messages(tmp_path: Path) -> None:
    source, rebuilt = tmp_path / "source.parquet", tmp_path / "rebuilt"
    rebuilt.mkdir()
    with duckdb.connect() as con:
        con.sql(AWKWARD_SQL).write_parquet(str(source))

    messages = list(kafka.day_messages(DAY, source))
    days = kafka.rebuild(iter(messages), rebuilt)

    assert len(messages) == 5, "one for the columns and one for each trip"
    assert days == [DAY]
    assert content(rebuilt / "2024-01-01.parquet") == content(source)


def test_a_day_without_trips_keeps_its_columns(tmp_path: Path) -> None:
    source, rebuilt = tmp_path / "source.parquet", tmp_path / "rebuilt"
    rebuilt.mkdir()
    with duckdb.connect() as con:
        con.sql(f"from ({AWKWARD_SQL}) limit 0").write_parquet(str(source))

    kafka.rebuild(kafka.day_messages(DAY, source), rebuilt)

    assert content(rebuilt / "2024-01-01.parquet") == content(source)


@pytest.mark.parametrize(
    "kind",
    ["INTERVAL", "DOUBLE, 1 as extra", "DECIMAL(12,2))", "double", "DOUBLE\n", "", 7],
)
def test_unknown_type_in_a_message_is_refused(tmp_path: Path, kind: object) -> None:
    messages = [day_message(columns=[["fare_amount", kind]]), b'["1.5"]']

    with pytest.raises(ValueError, match="columns"):
        kafka.rebuild(iter(messages), tmp_path)

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "messages",
    [
        [b"not json"],
        [day_message(batch_date="../../escape"), b'["1.5"]'],
        [day_message(path="/tmp/elsewhere"), b'["1.5"]'],
        [day_message(columns=[]), b"[]"],
        [day_message(), b'["1.5", "2.5"]'],
        [day_message(), b"[1.5]"],
        [day_message(), b'["not a number"]'],
        [day_message(trips=2), b'["1.5"]'],
        [day_message(), b'["1.5"]', day_message(), b'["1.5"]'],
    ],
    ids=[
        "not-json",
        "path-as-date",
        "path",
        "no-columns",
        "extra-cell",
        "number-not-text",
        "wrong-value",
        "missing-trip",
        "day-twice",
    ],
)
def test_malformed_messages_are_refused(tmp_path: Path, messages: list[bytes]) -> None:
    with pytest.raises(ValueError):  # the texts come from three libraries
        kafka.rebuild(iter(messages), tmp_path)


def test_column_name_in_a_message_is_never_sql(tmp_path: Path) -> None:
    name = 'x" , (select 1) as "y'

    kafka.rebuild(iter([day_message(columns=[[name, "DOUBLE"]]), b'["1.5"]']), tmp_path)

    assert content(tmp_path / "2024-01-01.parquet") == ([name], ["DOUBLE"], "[(1.5,)]")


def test_missing_broker_is_one_clear_error(
    doco_home: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(kafka, "BROKER", "127.0.0.1:1")
    monkeypatch.setattr(kafka, "TIMEOUT", 1)

    with pytest.raises(ConnectionError, match="--profile kafka"):
        kafka.through_stream(doco_home / "landing")

    assert capfd.readouterr().err == "", "the Kafka library printed lines of its own"


@pytest.mark.live
def test_clean_data_through_the_stream_gives_the_same_marts(
    doco_home: Path, clean_build: CleanBuild
) -> None:
    landing, db_path = doco_home / "landing", doco_home / "warehouse.duckdb"
    before = topics()

    assert kafka.through_stream(landing) == 31 * 24

    for path in sorted((doco_home / "clean" / "trips").iterdir()):
        assert content(landing / "trips" / path.name) == content(path)
    assert sorted(path.name for path in landing.iterdir()) == ["trips", "zones"]
    assert warehouse.load_landing(db_path) == []
    assert dbt.build(PIPELINE_DIR, db_path, doco_home / "dbt") == []
    assert warehouse.mart_digests(db_path) == warehouse.mart_digests(clean_build.db_path)
    assert topics() == before


@pytest.mark.live
def test_a_failure_deletes_the_topic_and_keeps_the_files(
    doco_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = topics()
    seen: list[set[str]] = []

    def fail(*_: object) -> list[date]:
        seen.append(topics() - before)
        raise ValueError("bad message")

    monkeypatch.setattr(kafka, "rebuild", fail)

    with pytest.raises(ValueError, match="bad message"):
        kafka.through_stream(doco_home / "landing")

    assert [len(new) for new in seen] == [1]
    assert topics() == before
    for path in (doco_home / "clean" / "trips").iterdir():
        assert (doco_home / "landing" / "trips" / path.name).read_bytes() == path.read_bytes()
