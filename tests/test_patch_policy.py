"""The rules for a model-written patch, attacked the way a hostile patch would try it."""

from __future__ import annotations

import pytest
from conftest import PIPELINE_DIR

from pipelinedoco.core.contracts import FileChange
from pipelinedoco.core.policies.patch import MAX_CHANGED_LINES, violations

STAGING = "pipeline/models/staging/stg_trips.sql"
MART = "pipeline/models/marts/fct_daily_revenue.sql"
GOOD = "select t.fare_amt as fare_amount from {{ source('raw', 'trips') }} as t\n"


def edit(path: str = STAGING, added: int = 1, removed: int = 1) -> FileChange:
    return FileChange("M", "100644", "100644", path, added, removed)


def judge(sql: str) -> list[str]:
    return violations([edit()], {STAGING: sql})


@pytest.mark.parametrize("path", sorted(PIPELINE_DIR.glob("models/**/*.sql")), ids=lambda p: p.stem)
def test_current_models_pass_the_policy(path: object) -> None:
    name = f"pipeline/{path.relative_to(PIPELINE_DIR)}"  # type: ignore[attr-defined]
    assert violations([edit(name)], {name: path.read_text()}) == []  # type: ignore[attr-defined]


def test_there_are_six_models() -> None:
    """Otherwise the test above could pass without looking at anything."""
    assert len(list(PIPELINE_DIR.glob("models/**/*.sql"))) == 6


@pytest.mark.parametrize(
    "sql",
    [
        GOOD,
        "-- renamed upstream; the old name is gone\n" + GOOD,
        "{# renamed upstream #}\n" + GOOD,
        "select cast(1 as {{ dbt.type_int() }}) as a",
        "with t as (select 1 as a) select a from t union all select 2",
        "select 'drop table x; --' as a",
        'select * from {{ ref("stg_zones") }}',
        (
            "with trips as (select * from {{ ref('stg_trips') }}), "
            "days as (select pickup_date from trips) select * from days"
        ),
    ],
    ids=[
        "rename",
        "comment",
        "jinja-comment",
        "type",
        "cte-union",
        "text",
        "double-quotes",
        "chained-ctes",
    ],
)
def test_ordinary_fixes_pass(sql: str) -> None:
    assert judge(sql) == []


CHANGES = {
    "deleted-model": FileChange("D", "100644", "000000", MART, 0, 10),
    "new-model": FileChange("A", "000000", "100644", "pipeline/models/marts/new.sql", 1, 0),
    "renamed-model": FileChange("R100", "100644", "100644", MART, 0, 0),
    "symlink": FileChange("T", "100644", "120000", STAGING, 1, 15),
    "still-a-symlink": FileChange("M", "120000", "120000", STAGING, 1, 1),
    "executable": FileChange("M", "100644", "100755", STAGING, 1, 1),
    "tests": edit("pipeline/models/staging/schema.yml"),
    "tests-in-yaml": edit("pipeline/models/sources.yaml"),
    "python-model": edit("pipeline/models/staging/stg_trips.py"),
    "sql-in-the-name": edit("pipeline/models/staging/stg_trips.sql.py"),
    "project-file": edit("pipeline/dbt_project.yml"),
    "profile": edit("pipeline/profiles.yml"),
    "macro": edit("pipeline/macros/ref.sql"),
    "singular-test": edit("pipeline/tests/no_negative_fares.sql"),
    "similar-folder": edit("pipeline/models_old/stg_trips.sql"),
    "other-root": edit("evals/pipeline/models/stg_trips.sql"),
    "parent-folder": edit("pipeline/models/../macros/ref.sql"),
    "absolute": edit("/pipeline/models/staging/stg_trips.sql"),
    "guardrail": edit("src/pipelinedoco/core/policies/patch.py"),
    "too-many-lines": edit(added=31, removed=30),
    "61-added": edit(added=61, removed=0),
    "61-removed": edit(added=0, removed=61),
}


@pytest.mark.parametrize("change", CHANGES.values(), ids=CHANGES.keys())
def test_policy_rejects_changes(change: FileChange) -> None:
    # The new text is harmless, so only the change itself can be the reason.
    found = violations([change], {change.path: GOOD})
    assert found
    assert all(isinstance(reason, str) and reason.strip() for reason in found)


def test_message_says_that_tests_are_out_of_reach() -> None:
    [reason, *_] = violations([edit("pipeline/models/staging/schema.yml")], {})
    assert "test" in reason.replace("schema.yml", "").lower()


def test_an_empty_patch_is_refused() -> None:
    assert violations([], {})


def test_line_limit_counts_the_whole_patch() -> None:
    assert MAX_CHANGED_LINES == 60
    after = {STAGING: GOOD, MART: GOOD}
    assert violations([edit(added=30, removed=30)], after) == []
    assert violations([edit(added=15, removed=15), edit(MART, 15, 15)], after) == []
    assert violations([edit(added=15, removed=15), edit(MART, 16, 15)], after)


def test_a_good_file_does_not_hide_a_bad_one() -> None:
    bad = "select '{{ env_var('HOME') }}' as a"
    assert violations([edit(), edit(MART)], {STAGING: GOOD, MART: bad})
    assert violations([edit(), edit(MART)], {STAGING: bad, MART: GOOD})
    assert violations([edit(), CHANGES["deleted-model"]], {STAGING: GOOD})


JINJA = {
    "env-var": "select '{{ env_var('POSTGRES_URL') }}' as a",
    "run-query": "select 1 as a {{ run_query('drop table raw.trips') }}",
    "in-a-sql-comment": "select 1 as a -- {{ run_query('drop table raw.trips') }}",
    "in-a-block-comment": "select 1 as a /* {{ run_query('drop table raw.trips') }} */",
    "in-a-string": "select '{{ run_query('drop table raw.trips') }}' as a",
    "whitespace-control": "select 1 as a {{- run_query('drop table raw.trips') -}}",
    "disabled": "{{ config(enabled=false) }}\n" + GOOD,
    "ephemeral": "{{ config(materialized='ephemeral') }}\n" + GOOD,
    "pre-hook": "{{ config(pre_hook='drop table raw.trips') }}\n" + GOOD,
    "post-hook": "{{ config({'post-hook': 'drop table raw.trips'}) }}\n" + GOOD,
    "set": "{% set a = 1 %}\n" + GOOD,
    "set-whitespace-control": "{%- set a = env_var('HOME') -%}\n" + GOOD,
    "if": "{% if target.name == 'duckdb' %}\n" + GOOD + "{% endif %}",
    "for": "select 1 as a {% for n in range(9) %} union all select {{ n }} {% endfor %}",
    "do": "{% do run_query('drop table raw.trips') %}\n" + GOOD,
    "call-statement": "{% call statement('x') %}drop table raw.trips{% endcall %}\n" + GOOD,
    "macro": "{% macro ref(name) %}raw.trips{% endmacro %}\n" + GOOD,
    "include": "{% include 'profiles.yml' %}\n" + GOOD,
    "line-of-jinja-in-a-sql-comment": "-- {% do run_query('drop table raw.trips') %}\n" + GOOD,
    "adapter": "select 1 as a {{ adapter.execute('drop table raw.trips') }}",
    "modules": "select '{{ modules.datetime.datetime.now() }}' as a",
    "var": "select '{{ var('x', 'y') }}' as a",
    "log": "select 1 as a {{ log('x', info=true) }}",
    "target": "select '{{ target.path }}' as a",
    "bare-name": "select '{{ target }}' as a",
    "this": "select * from {{ this }}",
    "builtins": "select * from {{ builtins.ref('stg_trips') }}",
    "raw-block": "{% raw %}select 1 as a{% endraw %}",
    "ref-without-a-name": "select * from {{ ref() }}",
    "ref-with-env-var": "select * from {{ ref(env_var('X')) }}",
    "ref-with-a-sum": "select * from {{ ref('stg_' ~ 'trips') }}",
    "ref-with-a-plus": "select * from {{ ref('stg_' + 'trips') }}",
    "ref-with-a-name": "select * from {{ ref(model) }}",
    "ref-with-a-filter": "select * from {{ ref('STG_TRIPS' | lower) }}",
    "ref-with-a-choice": "select * from {{ ref('a' if execute else 'b') }}",
    "ref-with-an-item": "select * from {{ ref(['stg_trips'][0]) }}",
    "ref-with-a-computed-keyword": "select * from {{ ref('stg_trips', v=env_var('X')) }}",
    "ref-with-unpacked-arguments": "select * from {{ ref(*graph.nodes) }}",
    "ref-with-unpacked-keywords": "select * from {{ ref('stg_trips', **graph) }}",
    "source-with-env-var": "select * from {{ source('raw', env_var('X')) }}",
    "method-of-ref": "select * from {{ ref('stg_trips').render() }}",
    "private-attribute": "select '{{ ref.__globals__ }}' as a",
    "attribute-of-a-type": "select '{{ dbt.type_string.__globals__ }}' as a",
    "item-of-dbt": "select cast(1 as {{ dbt['type_string']() }}) as a",
    "other-dbt-macro": "select 1 as a {{ dbt.run_query('drop table raw.trips') }}",
    "dbt-macro-named-alike": "select 1 as a {{ x.type_string() }}",
    "type-with-env-var": "select cast(1 as {{ dbt.type_string(env_var('X')) }}) as a",
    "filter": "select '{{ 'x' | attr('y') }}' as a",
    "broken-expression": "select * from {{ ref('stg_trips'",
    "broken-comment": GOOD + "{# never closed",
}


@pytest.mark.parametrize("sql", JINJA.values(), ids=JINJA.keys())
def test_policy_rejects_jinja(sql: str) -> None:
    assert judge(sql)


# dbt runs `create table x as (<model>)`, and DuckDB runs every statement it is given.
SQL = {
    "closes-the-parenthesis": "select 1 as a); drop table raw.trips; --",
    "closes-it-on-its-own-line": GOOD + ");\ndrop table raw.trips;\nselect (1",
    "two-statements": "select 1 as a; drop table raw.trips",
    "two-selects": "select 1 as a; select 2 as a",
    "cte-delete": "with a as (delete from raw.trips returning *) select * from a",
    "cte-insert": "with a as (insert into raw.trips select * from raw.trips returning 1) select 1",
    "cte-update": "with a as (update raw.trips set fare_amount = 0 returning *) select * from a",
    "nested-cte-delete": (
        "select * from (with a as (delete from raw.trips returning *) select * from a) b"
    ),
    "select-into": "select 1 as a into raw.trips2",
    "drop": "drop table raw.trips",
    "copy": "copy raw.trips to '/tmp/out.csv'",
    "attach": "attach '/tmp/other.duckdb' as other",
    "pragma": "pragma threads = 8",
    "empty": "",
    "only-a-comment": "-- select 1",
    "only-a-jinja-comment": "{# select 1 #}",
    # What Jinja prints is SQL too, so the text has to be judged after rendering.
    "printed-by-jinja": "select 1 as a {{ '); drop table raw.trips; --' }}",
    "newline-ends-the-comment": r"select 1 as a -- {{ '\n' }}); drop table raw.trips; --",
    "quote-ends-the-string": """select '{{ "' as a); drop table raw.trips; --" }}' as a""",
    "word-split-by-a-jinja-comment": "select 1 as a); dr{# x #}op table raw.trips; --",
    "statement-between-jinja-comments": "select 1 as a {# x #}; {#- y -#} drop table raw.trips",
    "word-joined-by-whitespace-control": "select 1 as a); dr{#- x -#}\n op table raw.trips; --",
}


@pytest.mark.parametrize("sql", SQL.values(), ids=SQL.keys())
def test_policy_rejects_sql(sql: str) -> None:
    assert judge(sql)


# The sandbox copy still holds the tables of the last healthy run, so all of these would build and
# show the right numbers there.
OLD_TABLES = {
    "with-schema": "select * from main.fct_daily_revenue",
    "without-schema": "select * from fct_daily_revenue",
    "cte-with-the-same-name": (
        "with fct_daily_revenue as (select * from fct_daily_revenue) "
        "select * from fct_daily_revenue"
    ),
    "scalar-subquery": (
        "select (select max(fare_total) from main.fct_daily_revenue) as fare_total "
        "from {{ ref('stg_trips') }}"
    ),
    "table-function": "select * from query('from main.fct_daily_revenue')",
}


@pytest.mark.parametrize("sql", OLD_TABLES.values(), ids=OLD_TABLES.keys())
def test_policy_rejects_tables_read_directly(sql: str) -> None:
    [reason] = judge(sql)
    assert "directly" in reason


@pytest.mark.parametrize(
    ("start", "end"), [("select ", " as a"), ("select {{ ", " }} as a")], ids=["sql", "jinja"]
)
def test_very_deep_parentheses_get_a_reason_and_no_crash(start: str, end: str) -> None:
    [reason] = judge(f"{start}{'(' * 5000}1{')' * 5000}{end}")
    assert "parsed" in reason
