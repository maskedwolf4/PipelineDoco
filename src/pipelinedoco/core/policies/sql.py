"""Accepts SQL only when it is a single SELECT."""

import sqlglot
from sqlglot import exp

WRITES = (exp.DML, exp.DDL, exp.Command, exp.Into)


def select_error(sql: str) -> str | None:
    """Why this is not exactly one SELECT, or None when it is."""
    try:
        parsed = sqlglot.parse(sql, read="duckdb")
    except sqlglot.errors.SqlglotError as exc:
        # Only the first line: the next ones repeat the SQL with terminal colours.
        return f"The SQL cannot be parsed: {str(exc).splitlines()[0]}"
    # A comment after the last semicolon is parsed as a Semicolon.
    statements = [s for s in parsed if s is not None and not isinstance(s, exp.Semicolon)]
    if len(statements) != 1:
        return f"Expected exactly one SELECT statement, found {len(statements)} statements"
    [statement] = statements
    if not isinstance(statement, exp.Query):
        return f"Only a SELECT is allowed, not {statement.key.upper()}"
    # A SELECT can still write: `with a as (delete ...) select ...` or `select ... into t`.
    if write := statement.find(*WRITES):
        return f"Only a SELECT is allowed, and this one contains {write.key.upper()}"
    return None
