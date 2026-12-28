"""Read-only tools that show the healing agent what happened. Their output is untrusted text."""

import asyncio
import json
import re
import subprocess
from collections.abc import Callable
from functools import wraps
from pathlib import PurePath

import duckdb
import psycopg
from mcp import Client
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, TextContent, Tool, ToolAnnotations

from pipelinedoco.adapters import git, postgres, warehouse
from pipelinedoco.core.policies.text import mask

MAX_CHARACTERS = 8000
TRIMMED = "\n[trimmed]"
DEPENDENCY = re.compile(r"\b(?:ref|source)\(([^)]*)\)")
QUOTED = re.compile(r"""['"]([^'"]+)['"]""")

server = MCPServer("pipelinedoco", log_level=None)  # None: leave the process's logging alone


def _clean(text: str) -> str:
    """Mask first: a cut through a secret would leave a part that no longer matches."""
    text = mask(text)
    if len(text) <= MAX_CHARACTERS:
        return text
    return text[: MAX_CHARACTERS - len(TRIMMED)] + TRIMMED


def _tool[**P](function: Callable[P, str]) -> Callable[P, str]:
    """Register a read-only tool whose output and known errors are masked and trimmed."""

    @wraps(function)
    def safe(*args: P.args, **kwargs: P.kwargs) -> str:
        try:
            return _clean(function(*args, **kwargs))
        except psycopg.Error:
            # psycopg can quote a badly written URL, password included.
            raise ToolError("The incident store cannot be read") from None
        except (
            ValueError,
            RuntimeError,
            OSError,
            duckdb.Error,
            subprocess.TimeoutExpired,
        ) as exc:
            raise ToolError(_clean(str(exc))) from None

    server.add_tool(safe, annotations=ToolAnnotations(read_only_hint=True), structured_output=False)
    return safe


def _incident(incident_id: str) -> dict[str, object]:
    incident = postgres.incident(incident_id)
    if incident is None:
        raise ValueError(f"There is no incident {incident_id}")
    return incident


@_tool
def get_incident(incident_id: str) -> str:
    """The incident record."""
    fields = [f"{name}: {value}" for name, value in _incident(incident_id).items()]
    return "\n".join(sorted(fields, key=len))  # shortest first, so a trim only cuts the longest


@_tool
def get_run_log(incident_id: str) -> str:
    """The error text of the failed step."""
    return str(_incident(incident_id)["error_text"])


@_tool
def get_schema_diff(incident_id: str) -> str:
    """Columns that were added, removed or changed type since the last healthy run."""
    diff = _incident(incident_id)["schema_diff"]
    if diff is None:
        return "Unknown: there was no healthy run to compare with"
    if not diff:
        return "No column changed since the last healthy run"
    return json.dumps(diff, indent=1, ensure_ascii=False)


@_tool
def get_lineage(incident_id: str) -> str:
    """Every model with the models and sources that it reads."""
    # By regex and not through dbt, because dbt may not be able to parse a broken project.
    lines = []
    for path in git.model_files():
        if path.endswith(".sql"):
            calls = DEPENDENCY.findall(git.show(path))
            parents = sorted({".".join(QUOTED.findall(call)) for call in calls})
            lines.append(f"{PurePath(path).stem} reads {', '.join(parents) or 'nothing'}")
    return "\n".join(lines)


@_tool
def get_model_sql(incident_id: str, model: str) -> str:
    """One model's committed SQL, and the schema.yml with its tests."""
    paths = git.model_files()
    path = next((p for p in paths if PurePath(p).name == f"{model}.sql"), None)
    if path is None:
        names = ", ".join(PurePath(p).stem for p in paths if p.endswith(".sql"))
        raise ValueError(f"There is no model {model}, choose one of: {names}")
    tests = str(PurePath(path).with_name("schema.yml"))
    return "\n\n".join(f"{p}\n{git.show(p)}" for p in (path, tests) if p in paths)


@_tool
def get_recent_metrics(incident_id: str) -> str:
    """Row counts and totals of this run and the ones before it, newest first."""
    runs: dict[object, list[str]] = {}
    for row in postgres.recent_metrics(str(_incident(incident_id)["run_id"])):
        lines = runs.setdefault(row["run_id"], [f"run {row['run_id']}"])
        lines.append(f"{row['model']}.{row['metric']}: {row['total']}")
    return "\n".join(line for lines in runs.values() for line in lines) or "No metrics yet"


@_tool
def run_readonly_sql(incident_id: str, sql: str) -> str:
    """The column names and at most 50 rows of one SELECT on the warehouse (DuckDB)."""
    columns, rows = warehouse.readonly_query(sql)
    return "\n".join(" | ".join(map(str, row)) for row in [columns, *rows])


def list_tools() -> list[Tool]:
    return asyncio.run(server.list_tools())


def call_tool(name: str, args: dict[str, object]) -> str:
    """Call a tool through an in-memory MCP client. Raises ToolError when it fails."""

    async def call() -> CallToolResult:
        async with Client(server) as client:
            return await client.call_tool(name, args)

    result = asyncio.run(call())
    text = "\n".join(part.text for part in result.content if isinstance(part, TextContent))
    if result.is_error:
        raise ToolError(text)
    return text
