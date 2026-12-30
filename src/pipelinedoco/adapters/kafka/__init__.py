"""A replayed stream: the landed trips go through a Kafka topic and come back as daily files."""

import json
import os
import re
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from datetime import date
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated
from uuid import uuid4

import duckdb
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, TypeAdapter

from pipelinedoco.adapters import warehouse

BROKER = "127.0.0.1:9092"
TIMEOUT = 15  # seconds, for each call to the broker

# The only types that a message can ask for: they become part of an SQL statement.
TYPES = {
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "FLOAT",
    "DOUBLE",
    "VARCHAR",
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE",
}
DECIMAL = re.compile(r"DECIMAL\([0-9]{1,2},[0-9]{1,2}\)")


def _known_type(kind: str) -> str:
    if kind not in TYPES and not DECIMAL.fullmatch(kind):
        raise ValueError(f"Unknown column type {kind!r}")
    return kind


class _Day(BaseModel):
    """The first message of a day. One message for each trip follows."""

    model_config = ConfigDict(strict=True, extra="forbid")

    batch_date: date
    trips: int = Field(ge=0)
    columns: list[tuple[str, Annotated[str, AfterValidator(_known_type)]]] = Field(min_length=1)


# The cells of a trip as text, because JSON numbers would change decimals and large integers.
_TRIP = TypeAdapter(list[str | None])


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def day_messages(day: date, path: Path) -> Iterator[bytes]:
    """One daily file as JSON messages."""
    with duckdb.connect() as con:
        table = con.read_parquet(str(path))
        columns = list(zip(table.columns, map(str, table.types), strict=True))
        cells = ", ".join(f"{_quoted(name)}::varchar" for name in table.columns)
        trips = table.project(cells).fetchall()
    first = {"batch_date": str(day), "trips": len(trips), "columns": columns}
    yield json.dumps(first).encode()
    for trip in trips:
        yield json.dumps(trip).encode()


def rebuild(messages: Iterator[bytes], folder: Path) -> list[date]:
    """Write the daily files from the messages alone. Anything unexpected is a ValueError."""
    days: list[date] = []
    with duckdb.connect() as con:
        for message in messages:
            day = _Day.model_validate_json(message)
            trips = [_TRIP.validate_json(trip) for trip in islice(messages, day.trips)]
            if day.batch_date in days:
                raise ValueError(f"{day.batch_date} came twice")
            if len(trips) != day.trips or any(len(trip) != len(day.columns) for trip in trips):
                raise ValueError(f"The trips of {day.batch_date} do not match its first message")
            cells = ", ".join(
                f"trip[{n}]::{kind} as {_quoted(name)}"
                for n, (name, kind) in enumerate(day.columns, start=1)
            )
            try:
                con.sql(
                    f"select {cells} from (select unnest(?::varchar[][]) as trip)",  # noqa: S608 - names are quoted, types come from TYPES
                    params=[trips],
                ).write_parquet(str(folder / f"{day.batch_date}.parquet"))
            except duckdb.Error as exc:
                raise ValueError(f"The trips of {day.batch_date} cannot be read: {exc}") from exc
            days.append(day.batch_date)
    return days


@contextmanager
def _new_topic() -> Iterator[str]:
    """A topic of our own, deleted at the end whatever happens."""
    # Without log_level the library prints its own lines on stderr.
    admin = AdminClient({"bootstrap.servers": BROKER, "log_level": 0})
    try:
        admin.list_topics(timeout=TIMEOUT)
    except KafkaException as exc:
        raise ConnectionError(
            f"No Kafka broker at {BROKER}: run `docker compose --profile kafka up -d kafka`"
        ) from exc
    topic = f"doco-trips-{uuid4()}"
    # One partition, because only within a partition does Kafka keep the order.
    new = NewTopic(topic, num_partitions=1, replication_factor=1)
    limits = {"operation_timeout": TIMEOUT, "request_timeout": TIMEOUT}
    try:
        admin.create_topics([new], **limits)[topic].result()
        yield topic
    finally:
        try:
            admin.delete_topics([topic], **limits)[topic].result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:  # it was never created
                raise


def _publish(topic: str, days: dict[date, Path]) -> int:
    """Send every day and return the number of messages."""
    sent = 0
    failed: list[KafkaError] = []

    def delivered(error: KafkaError | None, _: object) -> None:
        if error:
            failed.append(error)

    producer = Producer(
        {
            "bootstrap.servers": BROKER,
            "log_level": 0,
            "enable.idempotence": True,  # a retry neither repeats nor reorders messages
            "message.timeout.ms": TIMEOUT * 1000,
        }
    )
    for day, path in days.items():
        for message in day_messages(day, path):
            producer.produce(topic, message, on_delivery=delivered)
            sent += 1
        # shortcut: a day must fit in the producer's queue of 100,000, poll when it grows past that.
        unsent = producer.flush(TIMEOUT)
        if failed:
            raise KafkaException(failed[0])
        if unsent:
            raise TimeoutError(f"Kafka did not accept the trips of {day} in {TIMEOUT} s")
    return sent


def _read(topic: str, count: int) -> Generator[bytes]:
    """The first `count` messages of the topic."""
    settings = {
        "bootstrap.servers": BROKER,
        "log_level": 0,
        "group.id": topic,  # required, but assign() uses no group
        "enable.auto.commit": False,
    }
    with closing(Consumer(settings)) as consumer:
        consumer.assign([TopicPartition(topic, 0, 0)])
        while count:
            batch = consumer.consume(min(count, 1000), timeout=TIMEOUT)
            if not batch:
                raise TimeoutError(f"Kafka sent no message for {TIMEOUT} s, {count} are missing")
            for message in batch:
                if message.error():
                    raise KafkaException(message.error())
                yield message.value() or b""
            count -= len(batch)


def through_stream(landing: Path) -> int:
    """Replay the daily trip files through Kafka and return the number of trips.

    The files are replaced only after all of them were rebuilt from the messages.
    """
    trips = landing / "trips"
    # A day that has not arrived is not streamed, so it is still missing afterwards.
    days = {
        day: path for day in warehouse.BATCH_DAYS if (path := trips / f"{day}.parquet").exists()
    }
    try:
        with _new_topic() as topic, TemporaryDirectory(dir=landing) as folder:
            sent = _publish(topic, days)
            with closing(_read(topic, sent)) as messages:
                rebuilt = rebuild(messages, Path(folder))
            if rebuilt != list(days):
                raise ValueError("The stream did not return the days that were sent")
            for day, path in days.items():
                os.replace(Path(folder) / path.name, trips / f"{day}.parquet")
    except KafkaException as exc:
        raise ConnectionError(f"Kafka failed: {exc.args[0].str()}") from exc
    return sent - len(days)
