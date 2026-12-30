"""The text that every triage model reads: what went wrong, without names, values or paths."""

import re
from collections.abc import Mapping

from pipelinedoco.core.contracts import FailureKind, RelationDiff

LIMIT = 400
NUMBER = re.compile(r"-?[\d.]+")
TESTS = ("unique", "not_null", "accepted_values", "relationships")
# Private characters stand for the shape of a value until all numbers and names are replaced.
UPPER, LOWER, DIGIT = "\ue000", "\ue001", "\ue002"
SHAPES = str.maketrans({UPPER: "A", LOWER: "a", DIGIT: "9"})

ALSO_FAILED = "\n\nAlso failed: "
FIRST_ROWS = "\n\nFirst rows:\n"
LOG_PREFIX = re.compile(
    r"\x1b\[[0-9;]*m|^[ \t]*(\d{4}-\d\d-\d\d[ T])?\d\d:\d\d:\d\d([.,]\d+)?Z?[ \t]+", re.M
)
NOISE = [  # code excerpts and paths that say nothing about the cause
    (re.compile(r"^\s*LINE \d+:.*(\n\s*\^+\s*$)?", re.M), ""),
    (re.compile(r"^\s*compiled code at .*$", re.M), ""),
    (re.compile(r"\b(in|of) (model|test) \S+( \([^)\n]*\))?"), r"\1 \2 MODEL"),
    (re.compile(r"\s*Candidate functions:(.*\n?)*"), ""),
    (re.compile(r" by user \S+"), ""),
    (re.compile(r"\bthe trips\b"), "the rows"),  # our own detector's wording
]
PATTERNS = [
    (re.compile(r"[a-z]+://\S+"), "FILE"),
    (re.compile(r"\"(/|[^\"\n]*(/[^\"\n/]*/|\.parquet|\.csv|\.duckdb))[^\"\n]*\""), "FILE"),
    (re.compile(r"(?<!\w)'(/|[^'\n]*(/[^'\n/]*/|\.parquet|\.csv|\.duckdb))[^'\n]*'"), "FILE"),
    (re.compile(r"(?<![\w'\"])[\w.*-]*/[\w./*-]+"), "FILE"),
    (re.compile(r"\b[\w-]+\.(parquet|csv|duckdb|sql|json)\b"), "FILE"),
    (re.compile(r"(?i)\b(table|relation|table with name) [\"'`][^\"'`\n]+[\"'`]"), r"\1 TABLE"),
    (re.compile(r"(?i)\b(table with name) (?!TABLE\b)\S+"), r"\1 TABLE"),
    (re.compile(r"(?i)\b(identifier) '[^'\n]*'"), r"\1 COL"),
    (re.compile(r"(Unrecognized name: |Did you mean )(?!one of)[\w.]+"), r"\1COL"),
    (re.compile(r"\"[^\"\n]*\"|`[^`\n]*`"), "COL"),
]
SIGNATURE = re.compile(r"'([a-z_]+|[+*/<>=-]+)\([A-Z_, ()0-9]*\)'")  # sum(VARCHAR), no value
QUOTED_VALUE = re.compile(
    r"(?<!\w)'([^'\n]*)'|(?<=value: )([^\s;]+)|(?<=numeric: |.format: )\"([^\"\n]*)\""
    r"|(?<=integer: )\"([^\"\n]*)\"|(?<=timestamp: )\"([^\"\n]*)\""
)
CUT_OFF = re.compile(r"(?<![^\s(\[])[\"'`][^\"'`\n]+$", re.M)  # the log ends inside a quoted text
WORDS = [
    (re.compile(r"\b(stg|int|fct|dim|vw|obt)_\w+"), "MODEL"),
    (re.compile(r"\braw\w*\.\w+"), "TABLE"),
    (re.compile(r"\b(?=\w*[a-z])\w+_\w+\b"), "COL"),
    (re.compile(r"(?<![\w$])-?\d[\d,.:-]*(?<=\d)"), "N"),
    (re.compile(r"\b(COL|MODEL|TABLE|FILE|N)(\.(COL|N))+\b"), r"\1"),
    (re.compile(r"\b(COL|N)(, \1\b)+"), r"\1"),
    (re.compile(r"\s+"), " "),
]


def shape(value: str) -> str:
    """Z132 becomes A999: how a value is written, not what it is."""
    value = re.sub(r"\b(?=[a-f]*\d)[0-9a-f]{16,}\b", LOWER + DIGIT, value.strip())
    value = re.sub(r"[^\W\d_a-z]+", UPPER, value)
    value = re.sub(r"[^\W\d_" + UPPER + "]+", LOWER, value)
    return re.sub(r"\d{1,4}\d*", lambda digits: DIGIT * min(4, len(digits[0])), value)[:24]


def test_type(node: str) -> str:
    return next((name for name in TESTS if name in node), "other")


def _rows(sample: str) -> str:
    """The shape of the first two different rows. A cell that is only a number says N."""
    rows = []
    for line in sample.splitlines():
        cells = [
            "empty" if cell == "None" else "N" if NUMBER.fullmatch(cell) else shape(cell)
            for cell in line.split(", ")
        ]
        if (row := ", ".join(cells)) and row not in rows:
            rows.append(row)
    return " | ".join(rows[:2])


def _others(names: str) -> str:
    kinds = [
        "MODEL" if test_type(name) == "other" else f"{test_type(name)} test"
        for name in names.split(", ")
    ]
    return ", ".join(dict.fromkeys(kinds))


def _error(node: str, error: str, schema_diff: Mapping[str, RelationDiff] | None) -> str:
    body, _, others = LOG_PREFIX.sub("", error).partition(ALSO_FAILED)
    body, _, sample = body.partition(FIRST_ROWS)
    for pattern, new in NOISE:
        body = pattern.sub(new, body)
    # "/(VARCHAR, INTEGER)" is an operator, not a path.
    body = SIGNATURE.sub(lambda match: match[0].strip("'").replace("/(", "divide("), body)
    for pattern, new in PATTERNS[:5]:
        body = pattern.sub(new, body)
    # Identifiers in single quotes first, then every other quoted text is a value.
    for pattern, new in PATTERNS[5:9]:
        body = pattern.sub(new, body)
    body = QUOTED_VALUE.sub(lambda m: f"'{shape(next(filter(None, m.groups()), ''))}'", body)
    body = PATTERNS[9][0].sub("COL", body)
    body = CUT_OFF.sub("COL", body)

    names = {node: "MODEL"}
    for relation, diff in (schema_diff or {}).items():
        names |= {relation: "TABLE", relation.split(".")[-1]: "TABLE"}
        names |= dict.fromkeys([*diff.added, *diff.removed, *diff.type_changed], "COL")
    for name in sorted(names, key=len, reverse=True):
        body = re.sub(rf"(?<!\w){re.escape(name)}(?!\w)", names[name], body)
    for pattern, new in WORDS:
        body = pattern.sub(new, body)
    if sample:
        body += f" rows: {_rows(sample)}"
    if others:
        body += f" also failed: {_others(others)}"
    return body.translate(SHAPES).strip()


def _source(schema_diff: Mapping[str, RelationDiff] | None) -> str:
    if schema_diff is None:
        return "unknown"

    def kind(name: str) -> str:
        return name.split("(")[0]

    changes = []
    for diff in schema_diff.values():
        changes += [f"removed {kind(name)}" for name in diff.removed.values()]
        changes += [f"added {kind(name)}" for name in diff.added.values()]
        changes += [f"changed {kind(a)} to {kind(b)}" for a, b in diff.type_changed.values()]
    return "; ".join(list(dict.fromkeys(changes))[:4]) or "unchanged"


def clean(
    kind: FailureKind, node: str, error: str, schema_diff: Mapping[str, RelationDiff] | None
) -> str:
    """At most 400 characters about one incident. Names, numbers, values and paths are masked."""
    start = f"kind: {FailureKind(kind).value}\n"
    if kind == FailureKind.TEST_FAILURE:
        start += f"test: {test_type(node)}\n"
    end = f"\nsource: {_source(schema_diff)}"[:150]
    room = LIMIT - len(start) - len("error: ") - len(end)
    return f"{start}error: {_error(node, error, schema_diff)[:room]}{end}"
