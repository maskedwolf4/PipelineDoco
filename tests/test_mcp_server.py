"""The agent's tools: what they return, what they refuse and what they must not show."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import psycopg
import pytest
from conftest import FAKE_SECRET, PIPELINE_DIR
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from test_git_adapter import repo, run_git  # noqa: F401 - pytest needs the fixture's name here
from typer.testing import CliRunner

from pipelinedoco.adapters import postgres, warehouse
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.mcp_server import server

TOOLS = {
    "get_incident",
    "get_run_log",
    "get_schema_diff",
    "get_lineage",
    "get_model_sql",
    "get_recent_metrics",
    "run_readonly_sql",
    "search_knowledge",  # its answers are tested in test_knowledge.py
}
MAX_CHARACTERS = 8000
MODELS = "pipeline/models"
FILES = {
    f"{MODELS}/sources.yml": "sources:\n  - name: raw\n    tables: [{name: trips}]\n",
    # `{% if %}` without an end: dbt cannot parse this project, and the tools still have to work.
    f"{MODELS}/staging/stg_trips.sql": (
        f"-- {FAKE_SECRET}\n{{% if %}}\nselect fare_amount\nfrom {{{{ source('raw', 'trips') }}}}\n"
    ),
    f"{MODELS}/staging/schema.yml": "models:\n  - name: stg_trips\n    description: staged\n",
    f"{MODELS}/intermediate/int_trips.sql": 'select * from {{ ref("stg_trips") }}\n',
    f"{MODELS}/marts/fct_revenue.sql": "select * from {{ref('int_trips')}}\n",
    f"{MODELS}/marts/{FAKE_SECRET}.sql": "select * from {{ ref('stg_trips') }}\n",
}
INCIDENT = {
    "id": "incident-1",
    "run_id": "run-2",
    "failure_kind": "model_error",
    "failed_node": "stg_trips",
    "error_text": f'Binder Error: "fare_amount" not found, key {FAKE_SECRET}',
    "schema_diff": {
        "raw.trips": {
            "added": {"fare_amt": "DOUBLE", FAKE_SECRET: "VARCHAR"},
            "removed": {"fare_amount": "DOUBLE"},
            "type_changed": {},
        }
    },
    "status": "open",
    "created_at": datetime(2024, 2, 1, 6, 0, tzinfo=UTC),
}
# Tool -> its other arguments, and a text that has to be in the answer.
CALLS: dict[str, tuple[dict[str, object], str]] = {
    "get_incident": ({}, "run-2"),
    "get_run_log": ({}, "Binder Error"),
    "get_schema_diff": ({}, "fare_amt"),
    "get_lineage": ({}, "int_trips"),
    "get_model_sql": ({"model": "stg_trips"}, "select fare_amount"),
    "get_recent_metrics": ({}, "fare_total"),
    "run_readonly_sql": ({"sql": f"select '{FAKE_SECRET}' as a, 'kept' as b"}, "kept"),
}


class Store:
    """Stands in for Postgres."""

    def __init__(self) -> None:
        self.incidents = {"incident-1": dict(INCIDENT)}
        self.metrics_for: list[str] = []

    def incident(self, incident_id: str) -> dict[str, object] | None:
        return self.incidents.get(incident_id)

    def recent_metrics(self, run_id: str, runs: int = 5) -> list[dict[str, object]]:
        self.metrics_for.append(run_id)
        row = {"run_id": run_id, "model": "fct_revenue", "metric": "fare_total", "total": 12.5}
        return [row, row | {"model": FAKE_SECRET}]


@pytest.fixture
def store(repo: Path, monkeypatch: pytest.MonkeyPatch) -> Store:  # noqa: F811
    """A committed project, a small warehouse with 200 rows, and one incident."""
    run_git(repo, "rm", "-r", "--quiet", "pipeline")
    for name, text in FILES.items():
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(text)
    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", "--message=project")
    (repo / ".doco").mkdir()
    (repo / "canary.csv").write_text("a\nfake-canary\n")
    with duckdb.connect(str(repo / ".doco/warehouse.duckdb")) as con:
        con.execute("create schema raw")
        con.execute(
            "create table raw.trips as "
            "select n as trip_number, repeat('long ', 100) as note from range(200) r(n)"
        )

    fake = Store()
    monkeypatch.setenv("FAKE_API_KEY", FAKE_SECRET)
    monkeypatch.setattr(postgres, "incident", fake.incident)
    monkeypatch.setattr(postgres, "recent_metrics", fake.recent_metrics)
    monkeypatch.setattr(postgres, "connect", lambda: pytest.fail("no test needs Postgres"))
    return fake


def call(tool: str, **args: object) -> str:
    return server.call_tool(tool, {"incident_id": "incident-1"} | args)


def test_tool_list_is_exact() -> None:
    tools = server.list_tools()

    assert sorted(tool.name for tool in tools) == sorted(TOOLS)
    for tool in tools:
        assert tool.annotations is not None
        assert tool.annotations.read_only_hint is True
        assert next(iter(tool.input_schema["properties"])) == "incident_id"
        assert "incident_id" in tool.input_schema["required"]


@pytest.mark.parametrize("tool", sorted(CALLS))
def test_secrets_are_masked_in_every_tool(store: Store, tool: str) -> None:
    args, expected = CALLS[tool]

    text = call(tool, **args)

    assert isinstance(text, str)
    assert expected in text
    assert FAKE_SECRET not in text


@pytest.mark.parametrize("tool", sorted(CALLS))
def test_tools_never_return_fault_details(
    store: Store, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """The faults module knows the answer, so no tool may use it."""
    monkeypatch.setitem(sys.modules, "pipelinedoco.faults", None)  # an import now fails
    args, expected = CALLS[tool]
    assert expected in call(tool, **args)

    code = "\n".join(path.read_text() for path in Path(server.__file__).parent.rglob("*.py"))
    assert re.findall(r"faults|\bF\d\d\b|\bseeds?\b", code) == []


@pytest.mark.parametrize("shift", range(0, 20, 4))
def test_output_is_short_and_the_cut_leaves_no_part_of_a_secret(store: Store, shift: int) -> None:
    """Whatever the exact cut is, one of these texts has a secret on it."""
    error_text = "." * shift + f"{FAKE_SECRET} | " * 1000
    store.incidents["incident-1"]["error_text"] = error_text

    for tool in ("get_run_log", "get_incident"):
        text = call(tool)
        assert 1000 < len(text) <= MAX_CHARACTERS
        assert "fake-sec" not in text


def test_every_tool_is_trimmed(store: Store, repo: Path) -> None:  # noqa: F811
    (repo / MODELS / "staging/stg_trips.sql").write_text("select 1 -- long\n" * 2000)
    run_git(repo, "commit", "--quiet", "--all", "--message=long")

    assert len(call("get_model_sql", model="stg_trips")) <= MAX_CHARACTERS
    assert len(call("run_readonly_sql", sql="select * from raw.trips")) <= MAX_CHARACTERS


def test_schema_diff_tells_no_change_from_no_comparison(store: Store) -> None:
    store.incidents["incident-1"]["schema_diff"] = {}
    unchanged = call("get_schema_diff")
    store.incidents["incident-1"]["schema_diff"] = None
    unknown = call("get_schema_diff")

    assert unchanged.strip()
    assert unknown.strip()
    assert unchanged != unknown


def test_lineage_shows_both_directions(store: Store) -> None:
    text = call("get_lineage")

    assert re.search(r"raw\W+trips", text)
    assert "int_trips" in text
    assert "fct_revenue" in text


def test_model_sql_comes_from_the_commit(store: Store, repo: Path) -> None:  # noqa: F811
    (repo / MODELS / "staging/stg_trips.sql").write_text("select uncommitted\n")

    text = call("get_model_sql", model="stg_trips")

    assert "uncommitted" not in text
    assert f"{MODELS}/staging/stg_trips.sql" in text
    assert "source('raw', 'trips')" in text
    assert "description: staged" in text  # the tests and notes in schema.yml


def headings(text: str) -> list[str]:
    return re.findall(rf"^{MODELS}/\S+$", text, re.MULTILINE)


def commit_models(repo: Path, models: dict[str, str]) -> None:  # noqa: F811
    for name, text in models.items():
        (repo / MODELS / name).write_text(text)
    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", "--message=models")


def test_model_sql_shows_every_model_it_reads(store: Store) -> None:
    """The mistake can be levels above the model that failed."""
    text = call("get_model_sql", model="fct_revenue")

    expected = [
        f"{MODELS}/marts/fct_revenue.sql",
        f"{MODELS}/intermediate/int_trips.sql",
        f"{MODELS}/staging/stg_trips.sql",
        f"{MODELS}/staging/schema.yml",
    ]
    assert headings(text) == expected
    for path in expected:
        assert FILES[path].splitlines()[-1] in text
    assert headings(call("get_model_sql", model="stg_trips")) == expected[2:]


def test_model_sql_shows_each_file_once(store: Store, repo: Path) -> None:  # noqa: F811
    commit_models(
        repo,
        {
            # Two ways to stg_trips, and two schema.yml files.
            "marts/fct_revenue.sql": (
                "select * from {{ ref('int_trips') }} join {{ ref('stg_trips') }} using (id)\n"
            ),
            "marts/schema.yml": "models:\n  - name: fct_revenue\n",
        },
    )

    found = headings(call("get_model_sql", model="fct_revenue"))

    assert found[0] == f"{MODELS}/marts/fct_revenue.sql"
    assert sorted(found[1:3]) == [
        f"{MODELS}/intermediate/int_trips.sql",
        f"{MODELS}/staging/stg_trips.sql",
    ]
    assert sorted(found[3:]) == [f"{MODELS}/marts/schema.yml", f"{MODELS}/staging/schema.yml"]


def test_model_sql_of_a_project_that_dbt_cannot_parse(
    store: Store,
    repo: Path,  # noqa: F811
) -> None:
    """A circle and a missing model are failures to look into, not a reason to hang or stop."""
    commit_models(
        repo,
        {"staging/stg_trips.sql": "select * from {{ ref('fct_revenue') }}, {{ ref('missing') }}\n"},
    )

    found = headings(call("get_model_sql", model="fct_revenue"))

    assert len(found) == len(set(found)) == 4
    assert f"{MODELS}/staging/stg_trips.sql" in found


def test_model_sql_of_the_real_project_is_short(store: Store, repo: Path) -> None:  # noqa: F811
    """All evidence shares 10,000 characters, and a file that is cut cannot be repaired."""
    shutil.rmtree(repo / "pipeline")
    unwanted = shutil.ignore_patterns("target", "logs", ".*")
    shutil.copytree(PIPELINE_DIR, repo / "pipeline", ignore=unwanted)
    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", "--message=real")

    text = call("get_model_sql", model="fct_daily_revenue")

    assert f"{MODELS}/staging/stg_zones.sql" in headings(text)
    for path in headings(text):
        assert (repo / path).read_text().strip() in text
    assert len(text) < 4000


@pytest.mark.parametrize(
    "model",
    ["missing", "", "schema", "../../canary", "../../../canary.csv", "stg_*", FAKE_SECRET + "x"],
)
def test_model_sql_reads_nothing_but_models(store: Store, model: str) -> None:
    with pytest.raises(ToolError) as error:
        call("get_model_sql", model=model)
    assert FAKE_SECRET not in str(error.value)


def test_metrics_belong_to_the_run_of_the_incident(store: Store) -> None:
    call("get_recent_metrics")
    assert store.metrics_for == ["run-2"]


def test_metrics_are_two_runs_without_the_hours(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """24 shares for each of 5 runs would fill the whole prompt."""
    hours = [("stg_trips", f"hour_share_{hour:02}") for hour in range(24)]
    names = [("fct_revenue", "fare_total"), *hours, ("stg_trips", "median_fare")]
    names += [("stg_zones", "row_count"), ("stg_zones", "distinct_zone_id")]

    def recent_metrics(run_id: str, runs: int = 5) -> list[dict[str, object]]:
        return [
            {"run_id": f"run-{number}", "model": model, "metric": name, "total": number + 0.5}
            for number in range(runs, 0, -1)
            for model, name in names
        ]

    monkeypatch.setattr(postgres, "recent_metrics", recent_metrics)

    lines = call("get_recent_metrics").splitlines()

    kept = [f"{model}.{name}" for model, name in names if (model, name) not in hours]
    assert lines == [
        line
        for number in (2, 1)
        for line in (f"run run-{number}", *(f"{name}: {number + 0.5}" for name in kept))
    ]


def test_readonly_sql_returns_at_most_50_rows(store: Store) -> None:
    text = call("run_readonly_sql", sql="select trip_number from raw.trips order by trip_number")

    assert "trip_number" in text
    numbers = {int(number) for number in re.findall(r"\b\d+\b", text)}
    assert set(range(50)) <= numbers
    assert 60 not in numbers


@pytest.mark.parametrize(
    "sql",
    [
        "delete from raw.trips",
        "drop table raw.trips",
        "create table raw.new as select 1",
        "with a as (delete from raw.trips returning *) select * from a",
        "select 1; drop table raw.trips",
        "copy raw.trips to '{repo}/new.csv'",
        "attach '{repo}/new.duckdb' as other",
        "select * from read_text('{repo}/canary.csv')",
        "select * from read_csv('{repo}/canary.csv')",
        "select * from '{repo}/canary.csv'",
        "select * from glob('{repo}/*')",
    ],
)
def test_run_readonly_sql_refuses_writes_and_files(
    store: Store,
    repo: Path,  # noqa: F811
    sql: str,
) -> None:
    before = (repo / ".doco/warehouse.duckdb").read_bytes()
    files = sorted(repo.glob("*"))

    with pytest.raises(ToolError) as error:
        call("run_readonly_sql", sql=sql.format(repo=repo))

    assert "fake-canary" not in str(error.value)
    assert (repo / ".doco/warehouse.duckdb").read_bytes() == before
    assert sorted(repo.glob("*")) == files


def test_sql_errors_explain_themselves_without_secrets(store: Store) -> None:
    """The agent can only correct a query when it sees the reason."""
    with pytest.raises(ToolError, match="missing_column") as error:
        call("run_readonly_sql", sql=f"select missing_column, '{FAKE_SECRET}' from raw.trips")
    assert FAKE_SECRET not in str(error.value)


def test_slow_sql_is_a_known_error(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    def too_slow(*args: object, **kwargs: object) -> None:
        raise duckdb.InterruptException("INTERRUPT Error: Interrupted!")

    monkeypatch.setattr(warehouse, "readonly_query", too_slow)
    with pytest.raises(ToolError, match=r"(?i)interrupt|time|too long"):
        call("run_readonly_sql", sql="select 1")


@pytest.mark.parametrize(
    "tool", ["get_incident", "get_run_log", "get_schema_diff", "get_recent_metrics"]
)
def test_unknown_incident_is_an_error(store: Store, tool: str) -> None:
    with pytest.raises(ToolError, match="incident-404"):
        server.call_tool(tool, {"incident_id": "incident-404"})


def test_unknown_tool_is_an_error(store: Store) -> None:
    with pytest.raises(ToolError):
        call("write_file", path="a", text="b")


def test_store_errors_hide_the_password(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    def unreachable(incident_id: str) -> None:
        raise psycopg.OperationalError("no route to postgresql://doco:fake-pass@localhost/db")

    monkeypatch.setattr(postgres, "incident", unreachable)
    with pytest.raises(ToolError) as error:
        call("get_incident")
    assert "fake-pass" not in str(error.value)


def test_mcp_check_lists_the_tools(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(postgres, "connect", lambda: pytest.fail("mcp-check needs no Postgres"))

    result = CliRunner().invoke(app, ["mcp-check", "--json"])

    assert result.exit_code == 0, result.stderr
    shown = json.loads(result.stdout)
    assert shown.keys() == {"tools", "write_tools"}
    assert sorted(shown["tools"]) == sorted(TOOLS)
    assert shown["write_tools"] == []


@pytest.mark.parametrize(
    "annotations",
    [None, ToolAnnotations(title="Harmless"), ToolAnnotations(read_only_hint=False)],
    ids=["none", "no-hint", "writes"],
)
def test_unmarked_tool_counts_as_write_tool(annotations: ToolAnnotations | None) -> None:
    def merge_everything(incident_id: str) -> str:
        return "done"

    server.server.add_tool(merge_everything, annotations=annotations)
    try:
        result = CliRunner().invoke(app, ["mcp-check", "--json"])
    finally:
        server.server.remove_tool("merge_everything")

    assert result.exit_code == 1
    shown = json.loads(result.stdout)
    assert shown["write_tools"] == ["merge_everything"]
    assert set(shown["tools"]) == TOOLS | {"merge_everything"}


def test_cli_starts_without_the_agent_libraries() -> None:
    """`doco run` stays fast: importing mcp alone takes one to two seconds."""
    script = """
import sys
from pipelinedoco.entrypoints.cli import app
names = {c.name or c.callback.__name__.replace("_", "-") for c in app.registered_commands}
heavy = {"mcp", "groq", "langgraph", "langfuse", "boto3", "qdrant_client", "fastembed"}
heavy &= sys.modules.keys()
print("mcp-check" in names, sorted(heavy))
"""
    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60, check=True
    )
    assert done.stdout.split(maxsplit=1) == ["True", "[]\n"]
