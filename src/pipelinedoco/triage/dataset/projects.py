# ruff: noqa: S608 - all SQL is ours and runs on throwaway copies
"""The five public dbt projects and taxi: their raw data, what can break, and the real errors.

Three projects ship no data, so their raw tables are made here with SQL. All dates are fixed.
The second half breaks a project. It runs in a process of its own, without secrets, home folder
or network: see `isolate`.
"""

import fcntl
import http.server
import json
import os
import re
import shutil
import socket
import struct
import subprocess
import sys
import threading
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import httpx
import psycopg

from pipelinedoco import detector
from pipelinedoco.adapters import warehouse
from pipelinedoco.core.contracts import (
    FailureKind,
    Incident,
    Metric,
    NodeResult,
    Run,
    RunOutput,
    SchemaSnapshot,
)

DBT_UTILS = (
    "https://codeload.github.com/dbt-labs/dbt-utils/tar.gz/refs/tags/1.3.3",
    "b8a3ef129c8e79c40c41c2a49931c84b4a13e7ed7917fd0e9b27005ce31495bc",
)
type Column = tuple[str, str]  # raw table, column


@dataclass(frozen=True)
class Project:
    name: str
    url: str  # a pinned archive, or "" for a folder on this machine
    sha256: str
    folder: str  # the dbt project inside the archive
    package: str  # name in dbt_project.yml
    setup: str  # SQL that makes or completes the raw tables
    tables: tuple[str, ...]  # raw relations, "schema.table"
    # Numbers for the detector. A bucket is a batch of rows, and does not depend on their time.
    # raw and mart: bucket, count, total. events: bucket, hour, value.
    raw: str
    mart: str
    events: str
    names: tuple[str, str]  # the raw relation and the mart in the detector's text
    used: tuple[Column, ...] = ()  # F01, F07: a model reads it
    numbers: tuple[Column, ...] = ()  # F02: a model calculates with it or casts it
    keyed: tuple[str, ...] = ()  # F03: tables with a unique key
    foreign: tuple[Column, ...] = ()  # F04: a text key with a relationships test
    lookups: tuple[tuple[str, str], ...] = ()  # F06: table, SQL of a repeated row
    listed: tuple[tuple[str, str, tuple[str, ...]], ...] = ()  # F08: and values nobody knows
    required: tuple[Column, ...] = ()  # F09: has a not_null test
    measure: tuple[tuple[Column, ...], tuple[float, ...]] = ((), ())  # F10: and its factors
    times: tuple[tuple[str, tuple[str, ...]], ...] = ()  # F11: they move together
    seeds: bool = False
    exclude: tuple[str, ...] = ()  # dbt selectors that do not work with this version
    keep: tuple[str, ...] = ()  # model files to keep, all when empty
    variables: dict[str, int] = field(default_factory=dict)
    files: dict[str, str] = field(default_factory=dict)  # added to the project


def _test(kind: str, model: str, column: str, **arguments: object) -> dict[str, str]:
    """A generic test as a file, for a project that does not have it."""
    extra = "".join(f", {name}={value}" for name, value in arguments.items())
    call = f"test_{kind}(model=ref('{model}'), column_name='{column}'{extra})"
    return {f"tests/{kind}_{model}_{column}.sql": "{{ " + call + " }}\n"}


def _refers(model: str, column: str, to: str, key: str) -> dict[str, str]:
    return _test("relationships", model, column, to=f"ref('{to}')", field=f"'{key}'")


def _github(repo: str, commit: str) -> str:
    return f"https://codeload.github.com/{repo}/tar.gz/{commit}"


def _pairs(table: str, columns: str) -> tuple[Column, ...]:
    return tuple((table, column) for column in columns.split())


JAFFLE = Project(
    name="jaffle_shop",
    url=_github("dbt-labs/jaffle_shop_duckdb", "20cc904370818ceab08cf19f8fd196e9e81def88"),
    sha256="ff96229e2a4db2c0900a159a893f7f284f3b9b50d78a522e3d8273d289e35a0d",
    folder="",
    package="jaffle_shop",
    seeds=True,
    # The dates get a time of day, and the keys are text so that their format can change.
    setup="""
    create or replace table main.raw_customers as
        select * replace (id::varchar as id) from main.raw_customers;
    create or replace table main.raw_orders as
        select * replace (user_id::varchar as user_id,
            order_date::timestamp + (8 + id * 7 % 6) * interval 1 hour as order_date)
        from main.raw_orders;
    """,
    tables=("main.raw_orders", "main.raw_customers", "main.raw_payments"),
    raw="""select date '2018-01-01'
            + least(6, (o.order_date::date - date '2018-01-01') // 14)::integer * 14,
        count(distinct o.id),
        sum(p.amount) / 100 from main.raw_orders o
        left join main.raw_payments p on p.order_id = o.id group by 1""",
    mart="""select date '2018-01-01', sum(number_of_orders), sum(customer_lifetime_value)
        from main.customers""",
    events="""select date '2018-01-01'
            + least(6, (order_date::date - date '2018-01-01') // 14)::integer * 14,
        hour(order_date), amount
        from main.orders""",
    names=("raw_orders", "customers"),
    used=(
        *_pairs("main.raw_orders", "id user_id order_date status"),
        *_pairs("main.raw_payments", "id order_id payment_method amount"),
        *_pairs("main.raw_customers", "id first_name last_name"),
    ),
    numbers=_pairs("main.raw_payments", "amount"),
    keyed=("main.raw_orders", "main.raw_customers", "main.raw_payments"),
    foreign=_pairs("main.raw_orders", "user_id"),
    lookups=(("main.raw_customers", "*"),),
    listed=(
        ("main.raw_orders", "status", ("lost", "on_hold", "partially_shipped")),
        ("main.raw_payments", "payment_method", ("crypto", "pay_later", "voucher")),
    ),
    required=(
        *_pairs("main.raw_payments", "id amount"),
        *_pairs("main.raw_orders", "id user_id"),
        *_pairs("main.raw_customers", "id"),
    ),
    measure=(_pairs("main.raw_payments", "amount"), (0.01, 100, 0.001, 1000)),
    times=(("main.raw_orders", ("order_date",)),),
)

_SALES = "sales.salesorderheader"
_LINES = "sales.salesorderdetail"
ADVENTUREWORKS = Project(
    name="adventureworks",
    url=_github(
        "Data-Engineer-Camp/dbt-dimensional-modelling", "f04d1876137e212e8c133ba75622aeec98bab225"
    ),
    sha256="6036a724e41457fc00d97ea8079ef819c69699781f7d02fd114f0a564ed0c463",
    folder="adventureworks",
    package="adventureworks",
    seeds=True,
    # Fewer unused customers and cards, for speed. The dates get a time of day.
    setup=f"""
    delete from sales.customer where customerid not in (select customerid from {_SALES});
    delete from sales.creditcard where creditcardid not in
        (select creditcardid from {_SALES} where creditcardid is not null);
    update {_SALES} set orderdate = orderdate + (9 + salesorderid * 7 % 6) * interval 1 hour;
    """,
    tables=(
        _SALES,
        _LINES,
        "sales.customer",
        "sales.creditcard",
        "production.product",
        "production.productsubcategory",
        "person.address",
        "person.person",
    ),
    # Ten batches of mixed orders: its months have too few orders to compare them.
    raw=f"""select date '2011-05-01' + (h.salesorderid % 10)::integer, count(*),
        sum(d.unitprice * d.orderqty)
        from {_LINES} d join {_SALES} h using (salesorderid) group by 1""",
    mart="select date '2011-01-01', count(*), sum(revenue) from marts.obt_sales",
    events=f"""select date '2011-05-01' + (h.salesorderid % 10)::integer,
        hour(h.orderdate), d.unitprice
        from {_LINES} d join {_SALES} h using (salesorderid)""",
    names=("salesorderheader", "obt_sales"),
    used=(
        *_pairs(_SALES, "status customerid creditcardid shiptoaddressid orderdate salesorderid"),
        *_pairs(_LINES, "unitprice orderqty productid salesorderdetailid"),
        *_pairs("production.product", "name productnumber color"),
        *_pairs("person.person", "firstname lastname"),
        *_pairs("person.address", "city stateprovinceid"),
    ),
    numbers=(*_pairs(_LINES, "unitprice orderqty"), *_pairs(_SALES, "orderdate")),
    keyed=(_LINES, "sales.customer", "sales.creditcard", "production.product", "person.address"),
    foreign=(*_pairs(_SALES, "customerid"), *_pairs(_LINES, "productid")),
    lookups=(
        ("production.product", "*"),
        ("person.address", "*"),
        ("sales.creditcard", "*"),
        ("production.productsubcategory", "*"),
    ),
    listed=((_SALES, "status", ("7", "9", "12", "99")),),
    required=(
        *_pairs(_LINES, "unitprice orderqty"),
        *_pairs("production.product", "name"),
        *_pairs("sales.creditcard", "cardtype"),
    ),
    measure=(_pairs(_LINES, "unitprice"), (100, 0.01, 1000, 0.001)),
    times=((_SALES, ("orderdate",)),),
    files={
        **_test("accepted_values", "dim_order_status", "order_status", values=[1, 2, 3, 4, 5, 6]),
        **_refers("fct_sales", "customer_key", "dim_customer", "customer_key"),
        **_refers("fct_sales", "product_key", "dim_product", "product_key"),
    },
)

_HOURS = "interval 1 hour"
GITHUB = Project(
    name="github_issues",
    url=_github("lelouvincx/zero-dollar-data-stack", "5c9ef1fc44f83433143349b7ec3c845760c6a799"),
    sha256="16d5d566baeff0210c013d04211439b9a728cd174543a85b1b03134fa9bf776d",
    folder="transform",
    package="zero_dollar",
    seeds=True,
    variables={"lookback_days": 100000},  # the project counts back from today, our dates are fixed
    setup=f"""
    create schema raw_github;
    create table raw_github.repos as
    select r.repo_id as repo, 'https://github.com/' || r.repo_id as url, 'A tool' as description,
        ['Python', 'C++', 'Rust'][1 + r.n % 3] as language, 'MIT' as license,
        timestamp '2020-01-01' + r.n * interval 9 day as created_at,
        900 + 40 * r.n + d as stars, 80 + r.n as forks, 20 + d % 7 as open_issues,
        5 + d % 3 as open_pull_requests,
        timestamp '2024-03-01 06:00:00' + d * interval 1 day as snapshot_at
    from (select repo_id, row_number() over (order by repo_id) as n from main.tool_layers) r
    cross join range(30) days(d);
    create table raw_github.issues as
    with repos as (select distinct repo from raw_github.repos)
    select md5('i' || repo || n) as _dlt_id, repo, n as number, 'Issue ' || n as title,
        if(n % 3 = 0, 'OPEN', 'CLOSED') as state,
        timestamp '2024-03-01' + (n % 30) * interval 1 day
            + (9 + n * 7 % 6) * {_HOURS} as created_at,
        if(n % 3 = 0, null, timestamp '2024-04-05' + n * {_HOURS}) as closed_at,
        'user' || n % 9 as author_login, 'User' as author_type,
        if(n % 9 = 1, 'MEMBER', 'NONE') as author_association
    from repos cross join range(1, 61) t(n);
    create table raw_github.issues__comments as
    select i._dlt_id as _dlt_parent_id, k as _dlt_list_idx,
        i.created_at + (k + 1) * interval 20 minute as created_at,
        'user' || (i.number + k) % 9 as author_login, 'User' as author_type,
        if((i.number + k) % 9 = 1, 'MEMBER', 'NONE') as author_association
    from raw_github.issues i cross join range(3) t(k);
    create table raw_github.pull_requests as
    select repo, number + 1000 as number, 'Change ' || number as title,
        if(number % 2 = 0, 'MERGED', 'OPEN') as state, created_at,
        if(number % 2 = 0, created_at + number * {_HOURS}, null) as merged_at,
        if(number % 2 = 0, created_at + number * {_HOURS}, null) as closed_at,
        author_login, if(number % 2 = 0, 'user1', null) as merged_by_login, author_type,
        author_association
    from raw_github.issues;
    create table raw_github.releases as
    select repo, 'v1.' || n as tag_name, 'Release ' || n as name,
        timestamp '2024-03-01 12:00:00' + n * interval 5 day as published_at,
        timestamp '2024-03-01 11:00:00' + n * interval 5 day as created_at,
        false as is_prerelease
    from (select distinct repo from raw_github.repos) cross join range(5) t(n);
    """,
    tables=tuple(
        f"raw_github.{table}"
        for table in ("issues", "issues__comments", "pull_requests", "releases", "repos")
    ),
    raw="""select date '2024-03-01' + i.number::integer % 30, count(*), sum(c._dlt_list_idx)
        from raw_github.issues__comments c join (
            select distinct _dlt_id, number from raw_github.issues
        ) i on c._dlt_parent_id = i._dlt_id group by 1""",
    mart="select date '2024-03-01', count(*), sum(comment_index) from staging.stg_issue_comments",
    events="""select date '2024-03-01' + number::integer % 30,
            hour(opened_at), null from marts.fct_issues
        union all select snapshot_date, null, stars from marts.fct_repo_snapshots""",
    names=("issues", "stg_issue_comments"),
    used=(
        *_pairs("raw_github.issues", "repo number title state created_at closed_at author_login"),
        *_pairs("raw_github.pull_requests", "merged_at merged_by_login number state"),
        *_pairs("raw_github.repos", "language license stars snapshot_at"),
        *_pairs("raw_github.releases", "tag_name published_at is_prerelease"),
    ),
    # No model calculates with a number, so a time arrives as text that does not convert.
    numbers=(
        *_pairs("raw_github.issues", "created_at"),
        *_pairs("raw_github.pull_requests", "created_at"),
        *_pairs("raw_github.releases", "published_at"),
        *_pairs("raw_github.repos", "snapshot_at"),
    ),
    keyed=("raw_github.issues", "raw_github.pull_requests", "raw_github.releases"),
    foreign=(*_pairs("raw_github.issues", "repo"), *_pairs("raw_github.pull_requests", "repo")),
    lookups=(("raw_github.issues", "*"),),
    listed=(
        ("raw_github.issues", "state", ("LOCKED", "TRIAGE")),
        ("raw_github.pull_requests", "state", ("DRAFT", "QUEUED")),
    ),
    required=(
        *_pairs("raw_github.issues", "repo number"),
        *_pairs("raw_github.pull_requests", "number"),
        *_pairs("raw_github.releases", "tag_name"),
    ),
    measure=(_pairs("raw_github.repos", "stars"), (0.001, 0.01, 100, 1000)),
    times=(
        ("raw_github.issues", ("created_at", "closed_at")),
        ("raw_github.issues", ("created_at",)),
    ),
    files={
        **_test("accepted_values", "fct_issues", "state", values=["open", "closed"]),
        **_test("accepted_values", "fct_pull_requests", "state", values=["open", "merged"]),
    },
)

_TRACK = """
    'track' || t as track_id, 'Song ' || t as track_name, 150000 + t * 2000 as track_duration,
    false as track_is_explicit, 40 + t as track_popularity, 'album' || t % 15 as album_id,
    'Album ' || t % 15 as album_name, 2000 + t % 15 as album_release_year,
    ['album', 'single', 'compilation'][1 + t % 15 % 3] as album_type,
    'Artist ' || t % 15 as artist_name, 'Guest' as artist_name_others,
    'artist' || t % 15 as artist_id, 'guest1' as artist_id_others,
    0.5 as track_danceability, 0.6 as track_energy, t % 12 as track_key,
    -7.5 as track_loudness, 1 as track_mode, 0.05 as track_speechiness,
    0.2 as track_acousticness, 0.0 as track_instrumentalness, 0.1 as track_liveness,
    0.4 as track_valence, 50 + t % 15 as artist_popularity,
    10000 + t % 15 as artist_followers, ['rock', 'pop', 'jazz'][1 + t % 3] as artist_genre,
    'indie, folk' as artist_genre_others
"""
_PLAYS = "dbt_spotify.current_user_recently_played"
_TOP = "dbt_spotify.current_user_top_tracks"
_ARTISTS = "dbt_spotify.current_user_top_artists"
SPOTIFY = Project(
    name="spotify",
    url=_github("ftupas/dbt-spotify-analytics", "5cb4b49b81f276c32dcf0aeab58c2fed4e358d36"),
    sha256="a61703cdb4b77a1b1fce8f1bbe16d5cc07236875ba7915b7d27fbd1cc0ff2d61",
    folder="dbt",
    package="spotify",
    exclude=("test_name:expression_is_true",),  # written for an old dbt_utils
    setup=f"""
    create schema dbt_spotify;
    create table {_PLAYS} as
    select 'play' || n as songplays_id, {_TRACK},
        timestamp '2024-03-01' + (n % 28) * interval 1 day
            + (17 + n * 5 % 6) * {_HOURS} as track_played_at
    from (select n, n * 7 % 60 as t from range(560) r(n));
    create table {_TOP} as select t + 1 as track_rank, {_TRACK} from range(30) r(t);
    create table {_ARTISTS} as
    select t + 1 as artist_rank, * from (
        select t, {_TRACK} from range(15) r(t));
    """,
    tables=(_PLAYS, _TOP, _ARTISTS),
    raw=f"""select date '2024-03-01' + substr(songplays_id, 5)::integer % 28, count(*), count(*)
        from {_PLAYS} group by 1""",
    mart="select date '2024-03-01', count(*), count(*) from main.vw_songplays_albums",
    events="""select date '2024-03-01' + substr(songplays_id, 5)::integer % 28,
            hour(f.track_played_at), t.track_duration
        from main.fct_songplays f join main.dim_tracks t using (track_id)""",
    names=("current_user_recently_played", "vw_songplays_albums"),
    used=(
        *_pairs(_PLAYS, "songplays_id track_id track_played_at album_id artist_genre"),
        *_pairs(_TOP, "track_rank track_popularity track_energy album_type"),
        *_pairs(_ARTISTS, "artist_rank artist_followers artist_name"),
    ),
    keyed=(_PLAYS, _TOP, _ARTISTS),
    foreign=(*_pairs(_PLAYS, "artist_id"), *_pairs(_TOP, "artist_id")),
    # An exact copy disappears in the project's `union`, so one attribute differs.
    lookups=(
        (_TOP, "* replace (track_popularity + 1 as track_popularity)"),
        (_TOP, "* replace (track_energy + 0.1 as track_energy)"),
    ),
    listed=(
        (_PLAYS, "album_type", ("ep", "live", "audiobook")),
        (_TOP, "album_type", ("mixtape", "podcast")),
    ),
    required=(
        *_pairs(_PLAYS, "songplays_id track_id artist_id"),
        *_pairs(_TOP, "track_id artist_id"),
    ),
    measure=(
        (*_pairs(_PLAYS, "track_duration"), *_pairs(_TOP, "track_duration")),
        (0.001, 1000, 0.01, 100),
    ),
    times=((_PLAYS, ("track_played_at",)),),
    files=_refers("fct_songplays", "artist_id", "stg_top_artists", "artist_id")
    | _refers("fct_top_tracks", "artist_id", "stg_top_artists", "artist_id")
    | _test(
        "accepted_values", "stg_songplays", "album_type", values=["album", "single", "compilation"]
    )
    | _test(
        "accepted_values",
        "stg_top_tracks",
        "album_type",
        values=["album", "single", "compilation"],
    ),
)

_RIDES = "strava.activities"
_ZONES = "strava.activity_zones"
_BUCKETS = "strava.activity_zones__distribution_buckets"
_FLAGS = [
    "commute",
    "device_watts",
    "flagged",
    "from_accepted_tag",
    "has_heartrate",
    "display_hide_heartrate_option",
    "heartrate_opt_out",
    "has_kudoed",
    "manual",
    "private",
    "trainer",
]
_COUNTS = [
    "achievement_count",
    "pr_count",
    "athlete__resource_state",
    "athlete_count",
    "comment_count",
    "kudos_count",
    "map__resource_state",
    "photo_count",
    "total_photo_count",
    "resource_state",
]
_WORDS = [
    "location_city",
    "location_country",
    "location_state",
    "map__summary_polyline",
    "timezone",
    "upload_id_str",
    "visibility",
    "athlete__id",
    "external_id",
    "gear_id",
    "map__id",
    "_dlt_load_id",
]
STRAVA = Project(
    name="strava",
    url=_github("datadisciple/strava-datastack", "0d64a431d745216c1f6dcbfa4b5961ed6eb8111b"),
    sha256="392a85b5ecdd139cc398c3f260e752124bc7c469efc5ee7ab0d9cdb8ba4a8ad3",
    folder="transform",
    package="strava_transform",
    keep=(
        "stg_strava_activities",
        "stg_strava_activity_zones",
        "stg_strava_activity_zone_types",
        "fct_activities",
        "fct_activity_zones",
    ),
    setup=f"""
    create schema strava;
    create table {_RIDES} as
    select 'act' || n as id, 'Ride ' || n as name,
        timestamp '2024-03-01' + (n % 28) * interval 1 day
            + (6 + n * 5 % 6) * {_HOURS} as start_date,
        start_date + interval 1 hour as start_date_local,
        80.0::double as average_cadence, 140.0::double as average_heartrate,
        170.0::double as max_heartrate, 7.5::double as average_speed, 14.0::double as max_speed,
        190.0::double as average_watts, 200::bigint as weighted_average_watts,
        500::bigint as max_watts, 15::bigint as average_temp,
        (20000 + n * 37 % 9000)::double as distance, 3700::bigint as elapsed_time,
        3600::bigint as moving_time, 10.0::double as elev_low, 90.0::double as elev_high,
        300.0::double as total_elevation_gain, 700.0::double as kilojoules,
        ['Ride', 'Run', 'Walk'][1 + n % 3] as type, type as sport_type,
        40.0::double as suffer_score, 3600.0::double as utc_offset, 0::bigint as workout_type,
        'up' || n as upload_id, md5('a' || n) as _dlt_id,
        {", ".join(f"false as {name}" for name in _FLAGS)},
        {", ".join(f"1::bigint as {name}" for name in _COUNTS)},
        {", ".join(f"'text' as {name}" for name in _WORDS)}
    from range(280) r(n);
    create table {_ZONES} as
    select id as _activities_id, kind as type, 10.0::double as score, true as sensor_based,
        false as custom_zones, md5(id || kind) as _dlt_id, 'load1' as _dlt_load_id
    from {_RIDES} cross join (values ('heartrate'), ('power')) k(kind);
    create table {_BUCKETS} as
    select (k * 100)::bigint as min, (k * 100 + 99)::bigint as max, null::double as min__v_double,
        null::double as max__v_double, (60 + k * 30)::bigint as time, z._dlt_id as _dlt_root_id,
        z._dlt_id as _dlt_parent_id, k as _dlt_list_idx, md5(z._dlt_id || k) as _dlt_id
    from {_ZONES} z cross join range(5) t(k);
    """,
    tables=(_RIDES, _ZONES, _BUCKETS),
    raw=f"""select date '2024-03-01' + substr(a.id, 4)::integer % 28,
        count(*), sum(b.time) from {_BUCKETS} b
        join (select distinct _dlt_id, _activities_id from {_ZONES}) z on z._dlt_id = _dlt_parent_id
        join {_RIDES} a on a.id = z._activities_id group by 1""",
    mart="select date '2024-03-01', count(*), sum(zone_seconds) from main.fct_activity_zones",
    events="""select date '2024-03-01' + substr(activity_id, 4)::integer % 28,
            hour(started_at), distance_metric
        from main.fct_activities""",
    names=("activities", "fct_activity_zones"),
    used=(
        *_pairs(_RIDES, "id start_date distance moving_time average_speed type kudos_count"),
        *_pairs(_RIDES, "private map__id average_temp elev_high"),
        *_pairs(_ZONES, "type score custom_zones"),
        *_pairs(_BUCKETS, "min time _dlt_parent_id"),
    ),
    numbers=(
        *_pairs(_RIDES, "distance average_speed elev_low kilojoules average_temp max_speed"),
        *_pairs(_BUCKETS, "min max"),
    ),
    keyed=(_RIDES, _BUCKETS),
    foreign=_pairs(_ZONES, "_activities_id"),
    lookups=((_ZONES, "*"),),
    listed=(
        (_RIDES, "type", ("Swim", "Yoga", "EBikeRide")),
        (_ZONES, "type", ("cadence", "temperature")),
    ),
    required=(*_pairs(_RIDES, "id start_date distance"), *_pairs(_BUCKETS, "time")),
    measure=(_pairs(_RIDES, "distance"), (0.001, 100, 3.28084, 0.000621371)),
    times=((_RIDES, ("start_date", "start_date_local")), (_RIDES, ("start_date",))),
    files={
        "models/sources.yml": json.dumps(
            {
                "sources": [
                    {
                        "name": "strava",
                        "schema": "strava",
                        "tables": [
                            {"name": table.split(".")[1]} for table in (_RIDES, _ZONES, _BUCKETS)
                        ],
                    }
                ]
            }
        ),
        **_test("unique", "fct_activities", "activity_id"),
        **_test("unique", "fct_activity_zones", "activity_zone_id"),
        **_test("not_null", "fct_activities", "activity_id"),
        **_test("not_null", "fct_activities", "started_at"),
        **_test("not_null", "fct_activities", "distance"),
        **_test("not_null", "fct_activity_zones", "zone_seconds"),
        **_test(
            "accepted_values", "fct_activities", "activity_type", values=["Ride", "Run", "Walk"]
        ),
        **_test(
            "accepted_values",
            "fct_activity_zones",
            "zone_type",
            values=["heartrate", "power", "pace"],
        ),
        **_refers("fct_activity_zones", "activity_id", "fct_activities", "activity_id"),
    },
)

# Only tested on, never trained on. Its columns and values differ from those in `faults`.
TAXI = Project(
    name="taxi",
    url="",
    sha256="",
    folder="pipeline",
    package="pipelinedoco",
    setup="""
    create schema raw;
    create table raw.trips as
    with numbered as (
        select *, file_row_number as n from read_parquet('{data}/yellow_tripdata_2024-01.parquet',
            file_row_number = true)
        where tpep_pickup_datetime >= '2024-01-01' and tpep_pickup_datetime < '2024-02-01'
            and trip_distance < 200 and n % 97 = 5
        order by md5('triage:' || n) limit 3000)
    select * exclude (file_row_number, n), md5('triage:' || n) as trip_id,
        tpep_pickup_datetime::date as _batch_date from numbered;
    create table raw.zones as from read_csv('{data}/taxi_zone_lookup.csv');
    """,
    tables=("raw.trips", "raw.zones"),
    raw="""select _batch_date, count(*), sum(trip_distance::decimal(10, 2)) from raw.trips
        group by 1""",
    mart="""select date '2024-01-01', sum(trip_count), sum(distance_total)
        from main.fct_daily_revenue""",
    events="select pickup_date, pickup_hour, trip_distance from main.stg_trips",
    names=("trips", "fct_daily_revenue"),
    used=(
        *_pairs("raw.trips", "tpep_dropoff_datetime DOLocationID trip_id"),
        *_pairs("raw.zones", "Borough Zone service_zone LocationID"),
    ),
    numbers=(*_pairs("raw.trips", "payment_type tpep_dropoff_datetime"),),
    keyed=("raw.trips",),
    lookups=(("raw.zones", "*"),),
    listed=(("raw.trips", "payment_type", ("8", "11", "42", "-1")),),
    measure=(_pairs("raw.trips", "trip_distance"), (1609.344, 1000, 5280, 0.001)),
    times=(("raw.trips", ("tpep_pickup_datetime", "tpep_dropoff_datetime")),),
)

PROJECTS = {p.name: p for p in (JAFFLE, ADVENTUREWORKS, GITHUB, SPOTIFY, STRAVA, TAXI)}


VARIANTS = 20
UNSEEN_VARIANTS = 8  # F04 and F09, of which 4 per project are used
TAXI_VARIANTS = 30  # of which 4 per fault are used, and many resemble a training example
TEST_ONLY_FAULTS = ("F04", "F09")
LOUD, SILENT = (FailureKind.MODEL_ERROR,), (FailureKind.SILENT_DRIFT,)
SYMPTOMS: dict[str, tuple[FailureKind, ...]] = {
    "F01": LOUD,
    "F02": LOUD,
    "F03": (FailureKind.TEST_FAILURE,),
    "F04": (FailureKind.TEST_FAILURE,),
    "F05": (FailureKind.SOURCE_MISSING,),
    "F06": SILENT,
    "F07": LOUD,
    "F08": (FailureKind.TEST_FAILURE,),
    "F09": (FailureKind.TEST_FAILURE,),
    "F10": SILENT,
    "F11": SILENT,
    "F12": (FailureKind.INFRASTRUCTURE, FailureKind.SOURCE_MISSING),
}
SILENT_TEXTS = {"F06": " in raw.", "F10": "median_measure", "F11": "hour_share"}
TEST_TYPES = {"F03": "unique", "F04": "relationships", "F08": "accepted_values", "F09": "not_null"}

RENAMES = ("{0}_v2", "src_{0}", "{0}_value", "new_{0}", "{0}2")
TEXTS = (
    "'EUR ' || {0}::varchar",
    "'ca. ' || {0}::varchar || ' units'",
    "'kr ' || replace({0}::varchar, '.', ',')",
    "'~' || {0}::varchar",
    "'n/a'",
    "'#' || {0}::varchar",
)
KEYS = ("'K-' || {0}", "{0} || '/1'", "'00' || {0}", "{0} || '.00'", "'id:' || {0}")
SHARES = (3, 5, 9, 14, 31)  # every n-th row


class WrongSymptom(Exception):
    """A change did not cause the failure that its label promises."""


def isolate() -> None:
    """Leave the network. Only this process and its children can reach the loopback device."""
    os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNET)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        up = struct.pack("16sh14x", b"lo", 0x1 | 0x40)  # IFF_UP, IFF_RUNNING
        fcntl.ioctl(sock, 0x8914, up)  # SIOCSIFFLAGS


def _swap(table: str, column: str, value: str) -> str:
    """Replace a whole column, also when its type changes."""
    return f"create or replace table {table} as select * replace ({value} as {column}) from {table}"


def changes(project: Project, fault: str, n: int) -> str:
    """The SQL of variant n. Different variants change other columns, values or rows."""

    def pick[T](options: tuple[T, ...], step: int = 1) -> T:
        return options[n // step % len(options)]

    share = f"rowid % {pick(SHARES)} = {n % 3}"
    if fault in ("F01", "F07"):
        table, column = pick(project.used)
        if fault == "F07":
            return f"alter table {table} drop column {column}"
        new = pick(RENAMES).format(column)
        return f"alter table {table} rename column {column} to {new}"
    if fault == "F02":
        table, column = pick(project.numbers)
        text = pick(TEXTS, len(project.numbers)).format(column)
        return _swap(table, column, text)
    if fault == "F03":
        table = pick(project.keyed)
        return f"insert into {table} select * from {table} where {share}"
    if fault == "F04":
        table, column = pick(project.foreign)
        return _swap(table, column, pick(KEYS).format(f"{column}::varchar"))
    if fault == "F06":
        table, row = pick(project.lookups)
        return f"insert into {table} select {row} from {table} where {share}"
    if fault == "F08":
        table, column, values = pick(project.listed)
        value = pick(values, len(project.listed))
        return f"update {table} set {column} = '{value}' where {share}"
    if fault == "F09":
        table, column = pick(project.required)
        return f"update {table} set {column} = null where {share}"
    if fault == "F10":
        columns, factors = project.measure
        return "; ".join(
            _swap(name, column, f"({column} * {pick(factors)})::double") for name, column in columns
        )
    table, columns_ = pick(project.times)
    hours = pick((-5, 6, -4, 7, 8, -6, 9, -8))
    return ";".join(
        f"update {table} set {name} = {name} + {hours} * interval 1 hour" for name in columns_
    )


class Generator:
    """One project with clean data, ready to be broken many times."""

    def __init__(self, project: Project, source: Path, utils: Path | None, work: Path) -> None:
        from dbt.cli.main import dbtRunner  # slow to import

        self.project, self.work = project, work
        self.db, self.clean = work / "warehouse.duckdb", work / "clean.duckdb"
        self.code = work / "project"
        self._copy(source, utils)
        self._profile(files=False)
        os.environ |= {
            "DBT_PROFILES_DIR": str(self.code),
            "DBT_TARGET_PATH": str(work / "target"),
            "DBT_LOG_PATH": str(work / "logs"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "PYTHON_DOTENV_DISABLED": "1",
        }
        self.dbt = dbtRunner()
        with duckdb.connect(str(self.db)):
            pass  # dbt may not create a file while external access is off
        self.manifest: Any = self._dbt("parse").result
        self.dbt = dbtRunner(manifest=self.manifest)
        if project.seeds:
            self._profile(files=True)  # dbt reads the CSV files with DuckDB
            self._dbt("seed")
            self._close()
            self._profile(files=False)
        with duckdb.connect(str(self.db)) as con:
            con.execute(project.setup.replace("{data}", str(warehouse.DATA)))
        shutil.copyfile(self.db, self.clean)
        self.baseline: list[SchemaSnapshot] | None = None
        self.history: list[Metric] = []
        out = self._run("")
        self.baseline, self.history = out.snapshots, out.metrics
        if incident := detector.detect(out, self.baseline, self.history):
            raise WrongSymptom(f"{project.name} is not healthy: {incident.error_text}")
        self.nodes = sorted(
            node.name
            for node in self.manifest.nodes.values()
            if node.resource_type in ("model", "test") and node.package_name == project.package
        )

    def _copy(self, source: Path, utils: Path | None) -> None:
        """The project's models and macros, with our own settings instead of its settings."""
        project = self.project
        for folder in ("models", "macros", "seeds"):
            if (source / folder).is_dir():
                shutil.copytree(source / folder, self.code / folder)
        if project.keep:
            for path in (self.code / "models").rglob("*.*"):
                if path.suffix != ".sql" or path.stem not in project.keep:
                    path.unlink()
        for name, text in project.files.items():
            (self.code / name).parent.mkdir(parents=True, exist_ok=True)
            (self.code / name).write_text(text)
        if utils:
            shutil.copytree(utils, self.code / "dbt_packages" / "dbt_utils")
            needed = {"packages": [{"package": "dbt-labs/dbt_utils", "version": "1.3.3"}]}
            (self.code / "packages.yml").write_text(json.dumps(needed))
        settings: dict[str, Any] = {
            "name": project.package,
            "version": "1.0",
            "profile": "triage",
            "vars": project.variables,
            "models": {project.package: {"+materialized": "table"}},
        }
        if project.name in SCHEMAS:
            settings["models"][project.package] |= SCHEMAS[project.name]
        (self.code / "dbt_project.yml").write_text(json.dumps(settings))

    def _profile(self, files: bool) -> None:
        """The projects are other people's code: no files, no network, no extensions."""
        output = {
            "type": "duckdb",
            "path": str(self.db),
            "schema": "main",
            "threads": 1,
            "config_options": {"enable_external_access": files, "lock_configuration": True},
        }
        profile = {"triage": {"target": "duckdb", "outputs": {"duckdb": output}}}
        (self.code / "profiles.yml").write_text(json.dumps(profile))

    def _dbt(self, *command: str) -> Any:
        flags = ("--quiet", "--log-level", "none", "--log-level-file", "none", "--no-use-colors")
        result = self.dbt.invoke([*flags, *command, "--project-dir", str(self.code)])
        if result.exception or result.result is None:
            raise RuntimeError(f"dbt {command[0]} failed: {result.exception}")
        return result

    def _close(self) -> None:
        from dbt.adapters.duckdb.connections import DuckDBConnectionManager

        DuckDBConnectionManager.close_all_connections()  # type: ignore[no-untyped-call]

    def _run(self, sql: str, *exclude: str) -> RunOutput:
        """Change a copy of the clean data and build the project once."""
        self.db.with_name(self.db.name + ".wal").unlink(missing_ok=True)
        shutil.copyfile(self.clean, self.db)
        with duckdb.connect(str(self.db)) as con:
            try:
                con.execute(sql)
            except duckdb.Error as exc:
                raise WrongSymptom(f"{sql} cannot run: {exc}") from exc
            snapshots = self._snapshots(con)
        skip = [*self.project.exclude, *exclude]
        command = ["build", "--exclude-resource-type", "seed"]
        try:
            built = self._dbt(*command, *(["--exclude", *skip] if skip else []))
        finally:
            self._close()
        failures = [
            NodeResult(
                node=result.node.name,
                kind="test" if result.node.resource_type == "test" else "model",
                message=result.message or str(result.status),
                sample=self._sample(result.node.compiled_code or "")
                if result.status == "fail"
                else "",
            )
            for result in built.result.results
            if result.status in ("error", "fail", "runtime error")
        ]
        now = datetime(2024, 4, 1, tzinfo=UTC)
        run = Run(id="r", target="duckdb", started_at=now, finished_at=now, git_sha="")
        metrics = [] if failures else self._metrics()
        return RunOutput(run=run, snapshots=snapshots, metrics=metrics, failures=failures)

    def _sample(self, sql: str) -> str:
        """Sorted: DuckDB uses two threads here, so the first rows would differ between builds."""
        return warehouse.first_rows(self.db, f"select * from (\n{sql}\n) order by all")

    def _snapshots(self, con: duckdb.DuckDBPyConnection) -> list[SchemaSnapshot]:
        snapshots = []
        for table in self.project.tables:
            described = con.execute(f"describe {table}").fetchall()
            columns = {name: kind for name, kind, *_ in described}
            relation = f"raw.{table.split('.')[1]}"
            snapshots.append(SchemaSnapshot(run_id="r", relation=relation, columns=columns))
        return snapshots

    def _metrics(self) -> list[Metric]:
        """The project's numbers under the names that our detector knows."""
        rows: list[tuple[str, str, date | None, float]] = []
        with warehouse.readonly_connection(self.db) as con:
            for model, sql in (
                ("raw.trips", self.project.raw),
                ("fct_daily_revenue", self.project.mart),
            ):
                for bucket, count, total in con.execute(sql).fetchall():
                    rows.append((model, "trip_count", bucket, count))
                    rows.append((model, "fare_total", bucket, total))
            events = f"with events(bucket, hour, value) as ({self.project.events})"
            rows += con.execute(
                f"""{events} select 'stg_trips', 'median_fare', bucket, median(value)
                from events where value is not null group by bucket union all
                select 'stg_trips', format('hour_share_{{:02d}}', h), bucket,
                    count(*) filter (hour = h) / count(*)
                from events cross join range(24) hours(h) where hour is not null group by bucket, h
                """
            ).fetchall()
        return [
            Metric(run_id="r", model=model, metric=metric, batch_date=day, value=float(value or 0))
            for model, metric, day, value in rows
        ]

    def _renamed(self, incident: Incident) -> Incident:
        """Our detector's names for taxi become the names of this project."""
        if incident.failure_kind != FailureKind.SILENT_DRIFT:
            return incident
        raw, mart = self.project.names
        names = {
            "raw.trips": f"raw.{raw}",
            "fct_daily_revenue": mart,
            "stg_trips": f"stg_{raw}",
            "trip_count": "row_count",
            "fare_total": "measure_total",
            "median_fare": "median_measure",
        }
        error = incident.error_text
        for old, new in names.items():
            error = error.replace(old, new)
        node = names.get(incident.failed_node, incident.failed_node)
        return incident.model_copy(update={"failed_node": node, "error_text": error})

    def observe(self, sql: str, *exclude: str) -> Incident | None:
        """What the detector sees after this change. None: the change broke nothing."""
        incident = detector.detect(self._run(sql, *exclude), self.baseline, self.history)
        return self._renamed(incident) if incident else None

    def record(self, fault: str, variant: int, sql: str) -> dict[str, Any]:
        # A lookup without its uniqueness test is what makes F06 silent (D18).
        unique = ("test_name:unique", "unique_*") if fault == "F06" else ()
        return self._checked(fault, variant, sql, self.observe(sql, *unique))

    def _checked(
        self, fault: str, variant: int, change: str, incident: Incident | None
    ) -> dict[str, Any]:
        def stop(reason: str) -> None:
            where = f"{self.project.name} {fault} variant {variant} ({change})"
            raise WrongSymptom(f"{where}: {reason}")

        if incident is None:
            stop("nothing broke")
        assert incident  # noqa: S101 - for mypy
        if (
            incident.failure_kind not in SYMPTOMS[fault]
            or not incident.failed_node.startswith(TEST_TYPES.get(fault, ""))
            or SILENT_TEXTS.get(fault, "") not in incident.error_text
        ):
            stop(f"{incident.failure_kind} in {incident.failed_node}: {incident.error_text}")
        fields = {"failure_kind", "failed_node", "error_text", "schema_diff"}
        details = incident.model_dump(mode="json", include=fields)
        details["error_text"] = _stable(incident.error_text, self.work)
        start = {"project": self.project.name, "fault": fault, "variant": variant, "change": change}
        return start | details

    def load_failure(self, fault: str, variant: int, message: str, node: str) -> dict[str, Any]:
        now = datetime(2024, 4, 1, tzinfo=UTC)
        run = Run(id="r", target="duckdb", started_at=now, finished_at=now, git_sha="")
        failure = NodeResult(node=node, kind="load", message=message)
        # An unreadable relation has no snapshot, so its columns are unknown, not removed.
        kept = [s for s in self.baseline or [] if s.relation != node]
        out = RunOutput(run=run, snapshots=kept, metrics=[], failures=[failure])
        incident = detector.detect(out, self.baseline, self.history)
        return self._checked(fault, variant, _stable(message, self.work), incident)


# Folders that a project puts in a schema of their own. Our SQL uses these names.
SCHEMAS: dict[str, dict[str, Any]] = {
    "adventureworks": {"marts": {"+schema": "marts"}},
    "github_issues": {"staging": {"+schema": "staging"}, "marts": {"+schema": "marts"}},
}


def _stable(error: str, work: Path) -> str:
    """Remove what differs on every machine or run, so that the same seed gives the same file."""
    error = error.replace(str(work), "/srv/dbt").replace(str(warehouse.REPO), "/srv/doco")
    error = re.sub(
        r"held in \S+ \(PID \d+\)( by user \S+)?", "held in /usr/bin/python3 (PID 1)", error
    )
    return re.sub(r"(object at) 0x[0-9a-f]+", r"\1 0x0", error)


def broken_files(work: Path, table: str) -> Iterator[str]:
    """Real DuckDB errors for input files that are missing, empty or cut off."""
    folder = work / "landing" / table
    folder.mkdir(parents=True)
    with duckdb.connect() as con:

        def error(function: str, name: str) -> str:
            try:
                file = str(folder / name)
                con.execute(f"create or replace table t as from {function}(?)", [file])
            except duckdb.Error as exc:
                return str(exc)
            raise WrongSymptom(f"{name} can be read")

        good = folder / "good.parquet"
        con.execute(f"copy (select range as id from range(9000)) to '{good}' (format parquet)")
        data = good.read_bytes()
        (folder / "zipped.csv.gz").write_bytes(b"\x1f\x8b\x08\x00broken")
        (folder / "empty.parquet").write_bytes(b"")
        (folder / "cut.parquet").write_bytes(data[: len(data) // 2])
        (folder / "tiny.parquet").write_bytes(data[:7])
        (folder / "text.parquet").write_text("<html>Service moved</html>" * 9)
        (folder / "footer.parquet").write_bytes(data[:200] + data[-60:])
        (folder / "cut.json").write_text('[{"id": 1, "name": "a"}, {"id": 2, "na')
        yield error("read_parquet", "*/part-*.parquet")
        yield error("read_parquet", "2024-03-07.parquet")
        yield error("read_parquet", "empty.parquet")
        yield error("read_parquet", "cut.parquet")
        yield error("read_parquet", "tiny.parquet")
        yield error("read_parquet", "text.parquet")
        yield error("read_parquet", "footer.parquet")
        yield error("read_csv", "2024-03-07.csv")
        yield error("read_csv", "zipped.csv.gz")
        yield error("read_json", "cut.json")
        days = "2024-03-07.parquet", "2024-03-08.parquet"  # the message of warehouse.load_landing
        yield f"Daily file {days[0]} has not arrived in landing/{table}"
        yield f"Daily file {', '.join(days)} has not arrived in landing/{table}"


HOLD = "import duckdb, sys; c = duckdb.connect(sys.argv[1]); print('locked', flush=True); input()"


class _Unavailable(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        self.send_error(int(self.path[1:]))

    def log_message(self, format: str, *args: object) -> None:
        pass


def lost_connections(work: Path) -> Iterator[str]:
    """Real errors of a locked file, and of a server that is down, slow or busy."""
    path = str(work / "locked.duckdb")
    holder = subprocess.Popen(  # noqa: S603 - fixed command
        [sys.executable, "-I", "-c", HOLD, path],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    )
    assert holder.stdout  # noqa: S101 - for mypy
    holder.stdout.readline()
    try:
        for read_only in (False, True):
            try:
                duckdb.connect(path, read_only=read_only).close()
            except duckdb.Error as exc:
                yield str(exc)
    finally:
        holder.communicate(b"\n", timeout=20)

    def postgres(port: int) -> str:
        try:
            url = f"host=127.0.0.1 port={port} user=dbt dbname=raw connect_timeout=2"
            psycopg.connect(url).close()
        except psycopg.OperationalError as exc:
            return str(exc)
        raise WrongSymptom("The server answered")

    def get(port: int, path: str = "/") -> str:
        try:
            httpx.get(f"http://127.0.0.1:{port}{path}", timeout=0.5).raise_for_status()
        except httpx.HTTPError as exc:
            return f"{type(exc).__name__}: {exc}"
        raise WrongSymptom("The server answered")

    yield postgres(5433)
    yield get(8001)
    with socket.create_server(("127.0.0.1", 5434)):  # it accepts, and never answers
        yield postgres(5434)
        yield get(5434)
    with socket.create_server(("127.0.0.1", 5435)) as server:

        def reset() -> None:
            for _ in range(2):
                connection, _address = server.accept()
                connection.recv(1)
                linger = struct.pack("ii", 1, 0)  # close with a reset
                connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
                connection.close()

        thread = threading.Thread(target=reset, daemon=True)
        thread.start()
        yield postgres(5435)
        yield get(5435)
        thread.join(10)
    with http.server.HTTPServer(("127.0.0.1", 8002), _Unavailable) as web:
        threading.Thread(target=web.serve_forever, daemon=True).start()
        for status in (503, 502, 504, 429):
            yield get(8002, f"/{status}")
        web.shutdown()


def generate(
    generator: Generator,
    faults: tuple[str, ...] = tuple(SYMPTOMS),
    done: Mapping[tuple[str, int, str], dict[str, Any]] | None = None,
) -> Iterator[dict[str, Any]]:
    """Every record of one project. `done` holds the records of a build that did not finish.

    Fails after the last record if any change did not cause what its label says.
    """
    project, wrong = generator.project, []
    for fault in faults:
        if fault == "F02" and not project.numbers:
            continue  # Spotify never calculates with a raw column
        taxi = project.name == "taxi"
        count = TAXI_VARIANTS if taxi else VARIANTS
        if fault in TEST_ONLY_FAULTS:
            count = 0 if taxi else UNSEEN_VARIANTS
        table = f"raw.{project.tables[0].split('.')[1]}"
        messages: list[str] = []
        if fault == "F05":
            messages = list(broken_files(generator.work, table.removeprefix("raw.")))
        elif fault == "F12":
            messages = list(lost_connections(generator.work))
        for n in range(count):
            try:
                if messages:
                    node = "warehouse" if fault == "F12" else table
                    yield generator.load_failure(fault, n, messages[n % len(messages)], node)
                    continue
                sql = changes(project, fault, n)
                yield (done or {}).get((fault, n, sql)) or generator.record(fault, n, sql)
            except WrongSymptom as exc:
                wrong.append(str(exc))
    if wrong:
        raise WrongSymptom("\n".join(wrong))


def main(name: str, source: str, utils: str, work: str, out: str) -> None:
    """The child process: records of one project, one JSON object per line."""
    isolate()
    part = Path(out + ".part")
    lines = part.read_text().splitlines() if part.exists() else []
    earlier = [json.loads(line) for line in lines]
    done = {(r["fault"], r["variant"], r["change"]): r for r in earlier}
    generator = Generator(PROJECTS[name], Path(source), Path(utils), Path(work))
    with part.open("w") as file:
        for record in generate(generator, done=done):
            file.write(json.dumps(record | {"nodes": generator.nodes}) + "\n")
            file.flush()
    part.rename(out)
