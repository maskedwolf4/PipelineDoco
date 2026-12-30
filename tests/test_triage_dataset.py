"""The triage dataset: what a model may read, and that no test example leaks into training."""

from __future__ import annotations

import json
import os
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
from typer.testing import CliRunner

from pipelinedoco.core.contracts import FailureKind, RelationDiff, TriageExample
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.triage import dataset, text
from pipelinedoco.triage.dataset import projects

RENAMED = {"raw.payments": RelationDiff(added={"amt": "DOUBLE"}, removed={"amount": "DOUBLE"})}
MODEL_ERROR = """Runtime Error in model stg_payments (models/staging/stg_payments.sql)
  Binder Error: Referenced column "amount" not found in FROM clause!
  Candidate bindings: "order_id", "id", "amt"

  LINE 21:         amount / 100 as amount
                   ^
  compiled code at /home/someone/jaffle_shop/target/run/stg_payments.sql"""
TEST_ERROR = """Got 12 results, configured to fail if != 0

First rows:
Z132, Upper East Side, 7
Z4, JFK, 3

Also failed: relationships_fct_trips_zone_id__zone_id__ref_dim_zones_, stg_trips"""


def test_text_hides_names_values_and_project() -> None:
    model = text.clean(FailureKind.MODEL_ERROR, "stg_payments", MODEL_ERROR, RENAMED)
    test = text.clean(FailureKind.TEST_FAILURE, "unique_orders_order_id", TEST_ERROR, {})
    hidden: tuple[str, ...] = (
        "amount",
        "amt",
        "payments",
        "order",
        "jaffle",
        "someone",
        "Upper",
        "JFK",
        "132",
    )
    hidden += ("trips", "zone", "21", "target", "12")
    for name in hidden:
        assert name not in model + test
    assert model.startswith("kind: model_error\nerror: ")
    assert "Referenced column COL not found" in model
    assert "source: removed DOUBLE; added DOUBLE" in model
    assert "test: unique\n" in test
    assert "relationships test" in test


def test_text_hides_rows_behind_log_prefixes() -> None:
    logged = "\n".join(f"12:01:07  {line}" for line in TEST_ERROR.split("\n"))
    plain, prefixed = (
        text.clean(FailureKind.TEST_FAILURE, "unique_a_b", error, {})
        for error in (TEST_ERROR, logged)
    )
    assert prefixed == plain


def test_text_keeps_the_shape_of_a_value() -> None:
    error = "Conversion Error: Could not convert string '$12.50' to DECIMAL(12,2)"
    cleaned = text.clean(FailureKind.MODEL_ERROR, "stg_x", error, None)
    assert "'$99.99' to DECIMAL" in cleaned
    assert "source: unknown" in cleaned
    for error, shape in (
        ("Could not convert string 'n/a' to INT32", "string 'a/a' to INT32"),
        ('invalid timestamp field format: "at 2024-03-01 09:00:00", expected', "'a 9999-99-99 99:"),
        ("No magic bytes found at end of file '/landing/day.parquet'", "end of file FILE"),
    ):
        assert shape in text.clean(FailureKind.MODEL_ERROR, "stg_x", error, None)
    assert "A999" in text.clean(FailureKind.TEST_FAILURE, "not_null_a_b", TEST_ERROR, {})
    changed = {"raw.x": RelationDiff(type_changed={"fee": ("DECIMAL(12,2)", "VARCHAR")})}
    cleaned = text.clean(FailureKind.TEST_FAILURE, "not_null_a_b", TEST_ERROR * 9, changed)
    assert cleaned.endswith("source: changed DECIMAL to VARCHAR")
    assert len(cleaned) <= 400


@pytest.mark.parametrize(
    "error",
    [
        "Unrecognized name: amount; Did you mean amt? at [4:7]",
        "invalid identifier 'AMOUNT'",
        "A column with name `amount` cannot be resolved. Did you mean one of [`amt`, `total`]?",
        'invalid input syntax for type numeric: "amount"',
        "fare_amount of raw.payments is 5,000 on 2024-01-03, usually 5",
        "Bad double value: amount",
        'Binder Error: Referenced column "amount',
        "Could not convert string 'amount",
        "File doesn't exist: ['/landing/payments.csv']",
        "12:01:07  Binder Error\n12:01:07  LINE 7:    amount / 100\n12:01:07       ^^^^",
    ],
)
def test_text_hides_names_in_other_engines(error: str) -> None:
    cleaned = text.clean(FailureKind.MODEL_ERROR, "stg_payments", error, {}).lower()
    assert "amount" not in cleaned
    assert "amt" not in cleaned
    assert "payments" not in cleaned


def _example(name: str, split: str, words: str, **changes: Any) -> TriageExample:
    fields: dict[str, Any] = {
        "id": name,
        "project": "strava",
        "fault": "F01",
        "variant": 0,
        "split": split,
        "label": "fix",
        "failure_kind": "model_error",
        "failed_node": "stg_x",
        "error_text": words,
        "schema_diff": {},
        "text": words,
        "group": name,
        "rewritten": False,
    }
    return TriageExample(**fields | changes)


WORDS = " ".join(f"word{n}" for n in range(20))


def test_leakage_finds_taxi_f04_f09_and_near_duplicates() -> None:
    clean = [_example("a", "train", WORDS), _example("b", "seen", "something else entirely")]
    assert dataset.leakage(clean) == []
    planted = {
        "taxi": _example("p", "train", "one", project="taxi"),
        "F04": _example("p", "train", "two", fault="F04"),
        "F09": _example("p", "train", "three", fault="F09"),
        "near-duplicate": _example("p", "unseen_project", WORDS + " more", project="taxi"),
        "the same id": _example("a", "seen", "four"),
    }
    for what, example in planted.items():
        assert len(dataset.leakage([*clean, example])) == 1, what


def _records() -> list[dict[str, Any]]:
    """Enough different errors for every split, without dbt."""
    errors = [
        'Binder Error: Referenced column "a" not found in FROM clause! Candidate bindings: "b"',
        "Conversion Error: Could not convert string '$1' to DOUBLE",
        "Catalog Error: Table with name x does not exist!",
        "Parser Error: syntax error at or near something",
        "Out of Memory Error: failed to pin a block of this size",
        "Constraint Error: a value is not allowed here at all",
        "Invalid Input Error: the length of this list is wrong",
        "Not implemented Error: this kind of join is unknown to us",
    ]
    return [
        {
            "project": project,
            "fault": fault,
            "variant": n,
            "failure_kind": "model_error",
            "failed_node": f"stg_{fault}",
            "error_text": f"Runtime Error in model stg_x (models/stg_x.sql)\n  {error}",
            "schema_diff": {},
            "nodes": ["stg_a", "unique_a_b", "not_null_a_b", "fct_c"],
        }
        for project in ("strava", "spotify", "taxi")
        for fault in ("F01", "F02", "F04", "F09")
        for n, error in enumerate(errors * 3)
    ]


def test_groups_are_never_split() -> None:
    examples, dropped = dataset.split(_records())
    splits = defaultdict(set)
    for example in examples:
        splits[example.group].add(example.split)
    assert {len(found) for found in splits.values()} == {1}
    assert {"train", "seen"} <= {example.split for example in examples}
    assert dropped > 0  # the taxi errors above are the training errors
    assert dataset.leakage(examples) == []


def test_same_seed_same_file(tmp_path: Path) -> None:
    for name, seed in (("a", 1), ("b", 1), ("c", 2)):
        dataset.save(dataset.split(_records(), seed)[0], tmp_path / name)
    assert (tmp_path / "a").read_bytes() == (tmp_path / "b").read_bytes()
    assert (tmp_path / "a").read_bytes() != (tmp_path / "c").read_bytes()
    assert dataset.load(tmp_path / "a") == dataset.split(_records(), 1)[0]


def test_stats_fail_on_a_leak_or_another_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "dataset.jsonl"
    monkeypatch.setattr(dataset, "DATASET", path)
    examples = [_example("a", "train", WORDS), _example("b", "seen", "something else")]

    def exit_code(pin: bool) -> int:
        dataset.save(examples, path)
        dataset.write_summary(path, candidates=2, dropped=0)
        if pin:
            dataset.write_pointer(path)
        result = CliRunner().invoke(app, ["dataset", "stats", "--json"])
        assert json.loads(result.stdout)["examples"] == len(examples)
        return result.exit_code

    assert exit_code(pin=True) == 0
    examples.append(_example("c", "seen", "a third text"))
    assert exit_code(pin=False) == 1
    examples.append(_example("d", "seen", WORDS))
    assert exit_code(pin=True) == 1


SHOP = projects.Project(
    name="shop",
    url="",
    sha256="",
    folder="",
    package="shop",
    setup="""
    create schema raw;
    create table raw.orders as select n as id, 10.0 + n % 3 as price,
        timestamp '2024-03-01' + n * interval 1 hour as sold_at from range(240) r(n);
    """,
    tables=("raw.orders",),
    raw="""select date '2024-03-01' + id::integer // 24, count(*), sum(price)
        from raw.orders group by 1""",
    mart="select sold_on, order_count, total from main.fct_sales",
    events="select sold_at::date, hour(sold_at), price from main.stg_orders",
    names=("orders", "fct_sales"),
    used=(("raw.orders", "price"),),
    files={
        "models/stg_orders.sql": "select id, price, sold_at from raw.orders",
        "models/fct_sales.sql": "select sold_at::date as sold_on, count(*) as order_count, "
        "sum(price) as total from {{ ref('stg_orders') }} group by 1",
        "models/dim_days.sql": "select distinct sold_on from {{ ref('fct_sales') }}",
    }
    | projects._test("unique", "stg_orders", "id"),
)


@pytest.fixture(scope="module")
def shop(tmp_path_factory: pytest.TempPathFactory) -> Iterator[projects.Generator]:
    work = tmp_path_factory.mktemp("shop")
    with mock.patch.dict(os.environ, {"HOME": str(work)}):  # it also sets variables for dbt
        yield projects.Generator(SHOP, work / "nothing", None, work)


def test_benign_change_is_no_example(shop: projects.Generator) -> None:
    benign = "alter table raw.orders add column channel varchar default 'web'"
    assert shop.observe(benign) is None
    with pytest.raises(projects.WrongSymptom, match="nothing broke"):
        shop.record("F01", 0, benign)


def test_wrong_symptom_stops_the_build(shop: projects.Generator) -> None:
    renamed = projects.changes(SHOP, "F01", 0)
    record = shop.record("F01", 0, renamed)
    assert record["failure_kind"] == "model_error"
    assert '"price" not found' in record["error_text"]
    assert list(record["schema_diff"]["raw.orders"]["removed"]) == ["price"]
    with pytest.raises(projects.WrongSymptom, match="F03 variant 0"):
        shop.record("F03", 0, renamed)


def test_generator_process_gets_no_secrets(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    seen: dict[str, Any] = {}

    def run(command: list[str], **options: Any) -> Any:
        seen.update(options["env"])
        raise RuntimeError("stop here")

    monkeypatch.setenv("GROQ_API_KEY", "fake")
    monkeypatch.setattr("subprocess.run", run)
    monkeypatch.setattr(dataset, "_archive", lambda *_: tmp_path)
    monkeypatch.setattr(dataset, "_unpacked", lambda *_: tmp_path)
    with pytest.raises(RuntimeError, match="stop here"):
        dataset._raw("taxi", tmp_path)
    assert set(seen) == {"PATH", "HOME", "PYTHONHASHSEED"}
    assert seen["HOME"] != str(Path.home())
