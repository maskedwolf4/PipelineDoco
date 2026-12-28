"""What a model-written patch may change. An allowlist: anything not known to be safe is refused."""

import re
from collections.abc import Mapping

import sqlglot
from jinja2 import Environment, TemplateSyntaxError, nodes
from sqlglot import exp
from sqlglot.optimizer.scope import Scope, traverse_scope

from pipelinedoco.core.contracts import FileChange
from pipelinedoco.core.policies.sql import select_error

MAX_CHANGED_LINES = 60
MODEL_PATH = re.compile(r"pipeline/models/([\w-]+/)*[\w-]+\.sql")
STAND_IN = "from_ref_or_source"  # the database name of ref() and source() here, and nowhere else


def violations(changes: list[FileChange], after: Mapping[str, str]) -> list[str]:
    """Why the staged changes are refused, or [] when they are fine. `after` is path -> new text."""
    if not changes:
        return ["The patch changes nothing"]
    found = []
    lines = sum(change.added + change.removed for change in changes)
    if lines > MAX_CHANGED_LINES:
        found.append(f"The patch changes {lines} lines, at most {MAX_CHANGED_LINES} are allowed")
    for change in changes:
        kind = (change.status, change.old_mode, change.new_mode)
        if kind != ("M", "100644", "100644") or not MODEL_PATH.fullmatch(change.path):
            found.append(
                f"{change.path}: only the text of existing .sql files under pipeline/models/ may "
                "change. No file can be added, deleted, renamed or given another type, and tests "
                "and project settings are out of reach"
            )
        elif reason := _model_error(after[change.path]):
            found.append(f"{change.path}: {reason}")
    return found


def _model_error(text: str) -> str | None:
    """Why this is not a plain dbt model, or None when it is."""
    if "{%" in text:  # the parsed template no longer shows {% raw %}
        return "{% %} is not allowed"
    try:
        # Only parsed, never rendered: no code of the model runs here.
        template = Environment().parse(text)  # noqa: S701 - the result is SQL, not HTML
        parts = [_as_sql(node) for output in template.body for node in output.iter_child_nodes()]
        if None in parts:
            return "Jinja may only call ref(), source() or dbt.type_*(), with constant arguments"
        # dbt puts this text inside `create table x as (...)`, so it must be one whole SELECT.
        sql = "".join(part for part in parts if part)
        return select_error(sql) or _direct_read(sql)
    except (TemplateSyntaxError, sqlglot.errors.SqlglotError, RecursionError) as exc:
        return f"The model cannot be parsed: {exc}"


def _as_sql(node: nodes.Node) -> str | None:
    """The SQL that dbt would print here, or None when this is not allowed."""
    if isinstance(node, nodes.TemplateData):
        return node.data
    if not isinstance(node, nodes.Call) or node.dyn_args or node.dyn_kwargs:
        return None
    arguments = [*node.args, *(keyword.value for keyword in node.kwargs)]
    if not all(isinstance(argument, nodes.Const) for argument in arguments):
        return None
    match node.node:
        case nodes.Name(name="ref" | "source") if node.args:
            # Quoted like the real name, so quotes around it have the same effect.
            return f'"{STAND_IN}"."main"."{node.args[-1].as_const()}"'
        case nodes.Getattr(node=nodes.Name(name="dbt"), attr=attr) if attr.startswith("type_"):
            return "text"
    return None


def _direct_read(sql: str) -> str | None:
    """A table named without ref() or source().

    The sandbox copy still holds the tables of the last healthy run. A model that selects from its
    own old table would reproduce the right numbers and never see new data again.
    """
    [tree] = [s for s in sqlglot.parse(sql, read="duckdb") if isinstance(s, exp.Query)]
    # By scope, because in `with t as (select * from t)` the inner t is the real table.
    ctes = {
        id(node)
        for scope in traverse_scope(tree)
        for node, source in scope.selected_sources.values()
        if isinstance(source, Scope)
    }
    for table in tree.find_all(exp.Table):
        if table.catalog != STAND_IN and id(table) not in ctes:
            return f"{table.sql('duckdb')} is read directly, use ref() or source()"
    return None
