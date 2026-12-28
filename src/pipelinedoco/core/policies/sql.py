"""Accepts SQL only when it is a single SELECT."""

import duckdb
import sqlglot
from sqlglot import exp

WRITES = (exp.DML, exp.DDL, exp.Command, exp.Into)


def select_error(sql: str) -> str | None:
    """Why this is not exactly one SELECT, or None when it is. Runs nothing."""
    try:
        parsed = sqlglot.parse(sql, read="duckdb")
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
        sql_comments(sql)
        # DuckDB has the last word, because it runs every statement that it finds.
        if (count := len(duckdb.extract_statements(sql))) != 1:
            return f"Expected exactly one SELECT statement, DuckDB finds {count} statements"
    except Exception as exc:  # any kind: hostile text can crash a parser, and is then refused
        # Only the first line: the next ones repeat the SQL with terminal colours.
        reason = next(iter(str(exc).splitlines()), type(exc).__name__)
        return f"The SQL cannot be parsed: {reason}"
    return None


def sql_comments(sql: str) -> list[str]:
    """The text of every comment. Raises ValueError when sqlglot and DuckDB do not agree on them.

    `//*` is a division for sqlglot and starts a comment for DuckDB. What follows can then look like
    plain text to every check that uses sqlglot, and still run.
    """
    # Without a token after it, a comment that stands alone would be lost.
    tokens = sqlglot.tokenize(f"{sql}\n;", read="duckdb")
    comments = [comment for token in tokens for comment in token.comments]
    code = sql.encode()
    starts = [n for n, kind in duckdb.tokenize(sql) if kind == duckdb.token_type.comment]
    if len(starts) != len(comments) or not all(
        code.startswith(comment.encode(), start + 2)
        for start, comment in zip(starts, comments, strict=True)
    ):
        raise ValueError("it is not clear where its comments start and end")
    return comments
