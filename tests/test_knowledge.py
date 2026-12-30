"""The knowledge base: what may be in it, how it is searched, who sees it and when an eval stops.

Qdrant runs in memory, the web is a dictionary and the embedder is a fake that knows a few synonyms,
so nothing is downloaded and no model is loaded. Only the live tests at the end use the real ones.
"""

from __future__ import annotations

import importlib
import io
import json
import os
import re
import subprocess
import sys
import tomllib
import urllib.request
import zlib
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import pytest
import test_agent_graph
from click.testing import Result
from conftest import FAKE_SECRET, PIPELINE_DIR
from mcp.server.mcpserver.exceptions import ToolError
from test_agent_graph import (  # noqa: F401 - pytest needs the fixture's name here
    ERROR,
    EVIDENCE_TOOLS,
    FILES,
    HOSTILE,
    INCIDENT_ID,
    MODELS,
    STAGING,
    Agent,
    agent,
    make_long,
    shown_by,
    split,
)
from test_evaluation import (  # noqa: F401 - pytest needs the fixtures' names here
    SMOKE,
    World,
    finished,
    project,
    run_smoke,
    stopped,
    world,
)
from test_git_adapter import repo, run_git  # noqa: F401 - pytest needs the fixture's name here
from test_heal import Healing, Store, healing, store  # noqa: F401 - pytest needs the fixtures' names
from typer.testing import CliRunner

from pipelinedoco import agent as agent_package
from pipelinedoco import evaluation, faults
from pipelinedoco.adapters import postgres, warehouse
from pipelinedoco.agent import prompts
from pipelinedoco.core.contracts import Evidence, Outcome
from pipelinedoco.entrypoints.cli import app
from pipelinedoco.mcp_server import server

REAL_REPO = PIPELINE_DIR.parent
SOURCES = {"dbt_docs", "spark_errors", "runbooks", "incidents"}
MODES = ("dense", "keyword", "hybrid")
DRAFT = "Draft, needs owner review"
QUESTIONS = "evals/retrieval_questions.toml"
SEARCH = "search_knowledge"
KNOWN_ERRORS = (ValueError, RuntimeError, OSError)  # what a tool turns into one line


# What may be in the knowledge

# The owner writes this line in place of the draft line, and nobody else does.
REVIEWED = "Reviewed by the owner"

# F03 counts rows of the real data, which unit tests do not have. Its counts for seeds 1 to 6.
REPEATED_ROWS = (275, 513, 865, 293, 669, 1053)

# How a value of `FaultApplied.details` would show up in a text. Names, dates and formats count
# wherever they are. A small number is an ordinary word, so it counts only next to its unit, and one
# digit of percent not even there. `extra` is a column too, and counts only when written as code.
SHOWN_AS = {
    "column": r"(?<!\w){}(?!\w)",
    "new_name": r"(?<!\w){}(?!\w)",
    "format": r"(?<![\w.]){}(?!\w|\.\d)",
    "batch_date": r"{}",
    "zones": r"(?<![\w.,]){}(?!\w|[.,]\d)",
    "value": r"(?:type|code|value|=)\W{{0,3}}{}(?!\w|\.\d)",
    "percent": r"(?<![\w.]){}\s?(?:%|percent)",
    "rows": r"(?<![\w.,]){}(?!\w|[.,]\d)",
    "hours": r"(?<![\w.]){}[\s-]?h(?:ours?)?(?!\w)",
    "seconds": r"(?<![\w.]){}[\s-]?s(?:ec(?:ond)?s?)?(?!\w)",
    "first_day": r"(?<!\w)day {}(?!\w)",
}
GENERAL = [
    r"\b[FB]\d\d\b",
    r"seed",
    r"(?<![a-z])(?:taxis?|cabs?|trips?|zones?)(?![a-z])",  # also in stg_trips, but not in timezone
    r"\b2024-01\b",
    # The injected formats with any number in them. 0132 and 132.0 look like every other number.
    r"\$\d+\.\d",
    r"\bUSD \d",
    r"\d mi\b",
    r"\b(?:Z|LOC_|TLC-)\d",
]


def found(patterns: list[str], text: str) -> list[str]:
    text += "\n" + re.sub(r"(?<=[a-z])(?=[A-Z])", " ", text)  # PickupZone names a zone as well
    return [m[0] for pattern in patterns for m in re.finditer(pattern, text, re.IGNORECASE)]


@pytest.fixture
def injected(doco_home: Path, monkeypatch: pytest.MonkeyPatch) -> set[tuple[str, str]]:
    """Every (key, value) of the details for seeds 1 to 6. No data is changed for it."""
    monkeypatch.setattr(faults, "_rewrite", lambda paths, change: None)
    monkeypatch.setattr(faults, "_detach", lambda *command: "locked\n")
    pairs = set()
    for fault in faults.FAULTS.values():
        for seed in range(1, 7):
            for key, value in fault.apply(seed).details.items():
                parts = value.split(", ") if key == "zones" else [value]
                pairs |= {(key, part) for part in parts}
    assert len(faults.FAULTS) == 13
    assert "rows" not in dict(pairs)
    pairs |= {("rows", str(count)) for count in REPEATED_ROWS}
    # Ordinary words that every text about data needs.
    return pairs - {("value", "null"), *(("percent", str(digit)) for digit in range(10))}


@pytest.fixture
def answers(injected: set[tuple[str, str]], doco_home: Path) -> list[str]:
    """Patterns for everything that a text of ours must not contain."""
    with duckdb.connect() as con:
        names = {
            name
            for files in ("trips/*.parquet", "zones/zones.parquet")
            for name in con.read_parquet(str(doco_home / "clean" / files)).columns
        }
    assert {"fare_amount", "PULocationID", "extra", "Borough"} <= names
    pairs = injected | {("column", name) for name in names - {"extra"}}
    as_code = r"""[`'".]extra\b"""
    return [*GENERAL, as_code] + [
        SHOWN_AS[key].format(re.escape(value)) for key, value in sorted(pairs)
    ]


ANSWERS = [
    "This is what F07 does",
    "the seeds of the project",
    "stg_trips has an error",
    "one row for each zone",
    "PickupZone is empty",
    "`Fare_Amount` was renamed",
    "it is now called fare_amt",
    "the column `extra`",
    "amounts such as $4.20",
    "an amount like 'USD 7.10'",
    "keys like LOC_7",
    "keys like Z9",
    "a key written as 0132",
    "a key written as 132.0",
    "key 237 is there twice",
    "on 2024-01-08",
    "a new payment code 99",
    "type = 7",
    "30% of the amounts are empty",
    "moved by 5 hours",
    "it comes 20 seconds later",
    "wrong from day 15 on",
    "513 rows were there twice",
]
ORDINARY = [
    "Times without a timezone, 7 suppliers, 5 orders, 99 customers, 2 of 3 days",
    "Null amounts: 2 percent of the orders, 12% more, after 4 hours, on day 3",
    "Proceed with 3 steps. The total was 1,237.50, the ID 10132 is fine, version 2.132",
    "Are the extra rows copies? 10,513 records, not 10,000",
    "strip the text, a stripe, HTTP 503, SQLSTATE 22012, sort by code, then cast",
]


def test_answer_check_catches_answers_and_nothing_else(answers: list[str]) -> None:
    assert [text for text in ANSWERS if not found(answers, text)] == []
    assert {text: found(answers, text) for text in ORDINARY if found(answers, text)} == {}


def drafts() -> dict[str, str]:
    """Every text that we wrote, by its path in the repository."""
    paths = [*(REAL_REPO / "knowledge").rglob("*.md"), REAL_REPO / QUESTIONS]
    texts = {str(p.relative_to(REAL_REPO)): p.read_text() for p in paths if p.is_file()}
    assert len(texts) > 18, "the runbooks, incidents and questions are not written yet"
    return texts


def test_no_answers_in_the_knowledge(answers: list[str]) -> None:
    leaks = {name: found(answers, f"{name}\n{text}") for name, text in drafts().items()}

    assert {name: words for name, words in leaks.items() if words} == {}


def test_drafts_say_that_they_need_a_review() -> None:
    texts = {name: text.removeprefix("# ") for name, text in drafts().items()}

    first_lines = {name: text.partition("\n")[0] for name, text in texts.items()}
    assert {name: line for name, line in first_lines.items() if line not in (DRAFT, REVIEWED)} == {}


def test_drafts_have_the_agreed_form() -> None:
    texts = drafts()
    folders = [str(Path(name).parent) for name in texts]
    assert set(folders) == {"knowledge/runbooks", "knowledge/incidents", "evals"}
    assert 10 <= folders.count("knowledge/runbooks") <= 15
    assert 8 <= folders.count("knowledge/incidents") <= 10
    for name, text in texts.items():
        if name == QUESTIONS:
            continue
        assert len(re.findall(r"^# ", text, re.MULTILINE)) == 1, name
        sections = re.split(r"^## ", text, flags=re.MULTILINE)[1:]
        if name.startswith("knowledge/runbooks/"):
            assert sections, name
            assert max(map(len, sections)) <= 600, name
        else:
            assert len(text) <= 700 + len(DRAFT), name


def test_every_question_has_a_document() -> None:
    texts = drafts()
    pages = tomllib.loads((REAL_REPO / "knowledge/sources.toml").read_text())["dbt_docs"]["pages"]
    known = {("dbt_docs", page.removesuffix(".md")) for page in pages}
    known |= {(Path(name).parent.name, Path(name).stem) for name in texts}

    questions = tomllib.loads(texts[QUESTIONS])["question"]

    assert len(questions) == len({question["text"] for question in questions}) == 50
    assert {question["source"] for question in questions} == SOURCES
    for question in questions:
        assert question.keys() == {"text", "source", "document"}
        # `kb eval` checks the Spark errors, because their file is not in the repository.
        if question["source"] != "spark_errors":
            assert (question["source"], question["document"]) in known


def test_downloads_are_pinned() -> None:
    """Otherwise the same commit could be measured with two knowledge bases."""
    sources = tomllib.loads((REAL_REPO / "knowledge/sources.toml").read_text())

    assert re.search(r"^https://.*/[0-9a-f]{40}/website/docs/$", sources["dbt_docs"]["base_url"])
    assert re.search(r"^https://.*/v\d+\.\d+\.\d+/.*\.json$", sources["spark_errors"]["url"])
    assert {source["licence"] for source in sources.values()} == {"Apache-2.0"}


def test_knowledge_never_imports_the_store() -> None:
    """Otherwise an incident of the eval could get into the knowledge, with its answer."""
    script = """
import sys
for name in ("psycopg", "pipelinedoco.adapters.postgres", "pipelinedoco.pipeline",
             "pipelinedoco.faults", "pipelinedoco.evaluation", "pipelinedoco.agent"):
    sys.modules[name] = None  # an import now fails
from pipelinedoco import knowledge
from pipelinedoco.adapters import qdrant
print(knowledge.__file__, qdrant.__file__, sep="\\n")
"""
    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60
    )

    assert done.returncode == 0, done.stderr
    package, adapter = map(Path, done.stdout.splitlines())
    code = "\n".join(path.read_text() for path in [*package.parent.rglob("*.py"), adapter])
    # Nor later, inside a function, nor from the files of an eval.
    assert re.findall(r"postgres|psycopg|faults|doco_home|\.doco\b|jsonl", code) == []


# Loading and searching

LATE, REPEATED = ("runbooks", "late-delivery"), ("runbooks", "repeated-rows")
REFUNDS = ("incidents", "refund-sign")
PAGE = ("dbt_docs", "docs/build/data-tests")
DIVIDE = ("spark_errors", "DIVIDE_BY_ZERO")
# It shares no word with the runbook that it needs, nor with any other document.
PARAPHRASE, CODE = "export never shown yet", "DIVIDE_BY_ZERO"
CONCEPTS = [{"file", "export"}, {"arrives", "shown", "delivery"}, {"hours", "late", "yet"}]
PARAGRAPHS = [" ".join([word] * 115) for word in ("alpha", "bravo", "charlie")]
DOCS_URL = "https://example.com/dbt/{}/website/docs/"
SPARK_URL = "https://example.com/spark/v1.0.0/error-conditions.json"
SOURCES_FILE = f"""
[dbt_docs]
base_url = "{DOCS_URL.format("commit-1")}"
licence = "Apache-2.0"
pages = ["docs/build/data-tests.md"]

[spark_errors]
url = "{SPARK_URL}"
licence = "Apache-2.0"
"""
LIBRARY = {
    "knowledge/sources.toml": SOURCES_FILE,
    "knowledge/runbooks/late-delivery.md": f"""{DRAFT}

# Late delivery

## Symptoms

The file arrives hours after the run.

## First steps

Ask the supplier when the file arrives.
""",
    "knowledge/runbooks/repeated-rows.md": f"""{DRAFT}

# Repeated rows

## Symptoms

A unique test reports orders that exist twice.

## First steps

Compare the copies with each other.
""",
    "knowledge/incidents/orders-doubled.md": f"""{DRAFT}

# Orders doubled after a customer table change

## What happened

Two customer records had the same key.

## Repair

The join now reads each customer once.
""",
    "knowledge/incidents/refund-sign.md": f"""{DRAFT}

# Refunds became positive

A supplier dropped the minus sign, and revenue was too high for a week.
""",
}
DBT_PAGE = f"""---
title: "Add data tests to your DAG"
id: data-tests
---

## Generic checks

Write them in YAML:

```yaml
# this comment is not a heading
## and neither is this one
models: []
```

The line after the block belongs to it.

## Long story

{PARAGRAPHS[0]}

{PARAGRAPHS[1]}

{PARAGRAPHS[2]}
"""
SPARK_ERRORS = {
    "DIVIDE_BY_ZERO": {
        "message": ["Division by zero. Use `try_divide` to tolerate it."],
        "sqlState": "22012",
    },
    "CAST_INVALID_INPUT": {
        "message": ["The value <expression> cannot be cast to <targetType>."],
        "sqlState": "22018",
    },
    "UNRESOLVED_COLUMN": {
        "message": ["A name cannot be resolved."],
        "subClass": {"WITH_SUGGESTION": {"message": ["Did you mean <proposal>?"]}},
        "sqlState": "42703",
    },
    "INTERNAL_ERROR": {"message": ["<message>"], "sqlState": "XX000"},
    "INTERNAL_ERROR_BROADCAST": {"message": ["<message>"], "sqlState": "XX000"},
    "_LEGACY_ERROR_TEMP_0001": {"message": ["Invalid InsertIntoContext."]},
}


class Web:
    """Stands in for the internet: the body of each URL, and what was asked for."""

    def __init__(self) -> None:
        page = "docs/build/data-tests.md"
        self.bodies = {
            DOCS_URL.format("commit-1") + page: DBT_PAGE,
            DOCS_URL.format("commit-2") + page: DBT_PAGE.replace("Write them", "Put them"),
            SPARK_URL: json.dumps(SPARK_ERRORS),
        }
        self.asked: list[str] = []
        self.cut = 0  # how many bytes get lost on the way

    def urlopen(self, url: Any, *args: Any, **kwargs: Any) -> Any:
        assert kwargs.get("timeout") or len(args) > 1, "every external call needs a timeout"
        url = getattr(url, "full_url", url)
        self.asked.append(url)
        body = self.bodies[url].encode()
        response: Any = io.BytesIO(body[: len(body) - self.cut])
        response.status, response.headers = 200, {"Content-Length": str(len(body))}
        return response


def fake_embed(texts: list[str]) -> list[tuple[list[float], Any]]:
    """A dense vector by meaning, and a sparse one by exact word, for each text."""
    from qdrant_client.models import SparseVector

    vectors = []
    for text in texts:
        words = re.findall(r"\w+", text.lower())
        dense = [0.01] * 384
        for word in words:
            meaning = next((n for n, same in enumerate(CONCEPTS) if word in same), None)
            if meaning is not None:
                dense[meaning] += 1
            elif "_" not in word:  # to an embedding model, a code is noise
                dense[3 + zlib.crc32(word.encode()) % 381] += 0.2
        exact = sorted({zlib.crc32(word.encode()) for word in words})
        vectors.append((dense, SparseVector(indices=exact, values=[1.0] * len(exact))))
    return vectors


class Library:
    """A small knowledge base in a folder of its own, with Qdrant in memory."""

    def __init__(self, root: Path) -> None:
        from qdrant_client import QdrantClient

        self.root = root
        self.kb: Any = importlib.import_module("pipelinedoco.knowledge")
        self.qdrant: Any = importlib.import_module("pipelinedoco.adapters.qdrant")
        self.client = QdrantClient(":memory:")
        self.web = Web()
        self.embedded: list[str] = []

    def embed(self, texts: list[str], *, query: bool = False) -> list[tuple[list[float], Any]]:
        self.embedded += texts
        return fake_embed(texts)

    def documents(self, query: str, mode: str = "hybrid", limit: int = 5) -> list[tuple[str, str]]:
        return [(hit.source, hit.document) for hit in self.kb.search(query, mode, limit)]

    def everything(self) -> set[str]:
        """The text of every chunk: a search by meaning leaves nothing out."""
        return {hit.text for hit in self.kb.search("x", "dense", 100)}

    def ask(self, *questions: tuple[str, tuple[str, str]], first_line: str = f"# {DRAFT}") -> None:
        items = [
            f'[[question]]\ntext = "{text}"\nsource = "{source}"\ndocument = "{document}"\n'
            for text, (source, document) in questions
        ]
        (self.root / "evals").mkdir(exist_ok=True)
        (self.root / QUESTIONS).write_text("\n".join([first_line, *items]))

    def edit(self, name: str, old: str, new: str) -> None:
        text = (self.root / name).read_text()
        assert old in text
        (self.root / name).write_text(text.replace(old, new))


def write_library(root: Path) -> None:
    for name, text in LIBRARY.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)


@pytest.fixture
def library(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Library:
    root = tmp_path / "library"
    write_library(root)
    monkeypatch.setattr(warehouse, "REPO", root)
    monkeypatch.setenv("EMBEDDING_MODEL", "fake-embedding")
    monkeypatch.setenv("QDRANT_URL", "http://127.0.0.1:1")  # nothing listens here
    fake = Library(root)
    monkeypatch.setattr(urllib.request, "urlopen", fake.web.urlopen)
    monkeypatch.setattr(fake.qdrant, "client", lambda: fake.client)
    monkeypatch.setattr(fake.qdrant, "embed", fake.embed)
    return fake


@pytest.fixture
def loaded(library: Library) -> Library:
    library.kb.load()
    return library


@pytest.fixture
def unreachable(loaded: Library, monkeypatch: pytest.MonkeyPatch) -> Library:
    from qdrant_client import QdrantClient

    gone = QdrantClient(url="http://127.0.0.1:1", timeout=1, check_compatibility=False)
    monkeypatch.setattr(loaded.qdrant, "client", lambda: gone)
    return loaded


def doco(*args: str) -> Result:
    return CliRunner().invoke(app, [*args, "--json"])


def assert_one_line_error(result: Result, named: str) -> None:
    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit), result.exception
    assert result.stdout == ""
    assert named in result.stderr
    assert len(result.stderr.splitlines()) == 1


def test_every_source_is_cut_its_own_way(library: Library) -> None:
    chunks = library.kb.load()
    stats = library.kb.stats()

    assert stats.keys() == SOURCES
    assert chunks == {source: numbers["chunks"] for source, numbers in stats.items()}
    assert stats["runbooks"] == {"documents": 2, "chunks": 4}  # one for each section
    assert stats["incidents"] == {"documents": 2, "chunks": 2}
    # One for each error, without the internal and the nameless old ones.
    assert stats["spark_errors"] == {"documents": 3, "chunks": 3}
    assert stats["dbt_docs"]["documents"] == 1
    assert 3 <= stats["dbt_docs"]["chunks"] <= 4  # one section, and a long one in parts


def test_hits_say_where_they_come_from(loaded: Library) -> None:
    hits = loaded.kb.search("anything", "dense", 100)

    assert len(hits) == sum(numbers["chunks"] for numbers in loaded.kb.stats().values())
    assert all(hit.title and hit.url and hit.text.strip() for hit in hits)
    titles = {(hit.source, hit.document): hit.title for hit in hits}
    assert {source for source, _ in titles} == SOURCES
    assert "Late delivery" in titles[LATE]
    assert "Add data tests to your DAG" in titles[PAGE]
    assert CODE in titles[DIVIDE]
    [incident] = [hit.text for hit in hits if hit.document == "orders-doubled"]
    assert "Two customer records" in incident
    assert "The join now reads" in incident
    assert not re.search("_LEGACY|INTERNAL_ERROR", str(hits))


def test_long_sections_are_split_between_paragraphs(loaded: Library) -> None:
    hits = loaded.kb.search("x", "dense", 100)
    texts = [hit.text for hit in hits if (hit.source, hit.document) == PAGE]

    assert all(len(text) <= 1600 for text in texts)  # 1,500 and a heading
    for paragraph in PARAGRAPHS:
        assert sum(paragraph in text for text in texts) == 1
    # A comment in a code block looks like a heading.
    [whole] = [text for text in texts if "models: []" in text]
    for line in ("Write them in YAML", "# this comment", "## and neither", "The line after"):
        assert line in whole


def test_exact_error_code_is_found_by_keyword(loaded: Library) -> None:
    assert loaded.documents(f"[{CODE}] failed", "keyword")[0] == DIVIDE
    assert loaded.documents(CODE, "keyword") == [DIVIDE]


def test_paraphrase_is_found_by_meaning(loaded: Library) -> None:
    assert loaded.documents(PARAPHRASE, "dense")[0] == LATE
    assert loaded.documents(PARAPHRASE, "keyword") == []


def test_hybrid_merges_both(loaded: Library) -> None:
    query, both = f"{CODE} {PARAPHRASE}", {DIVIDE, LATE}

    assert set(loaded.documents(query, "dense", 2)) & both == {LATE}
    assert set(loaded.documents(query, "keyword", 2)) & both == {DIVIDE}
    assert set(loaded.documents(query, "hybrid", 2)) == both
    assert loaded.documents(query) == loaded.documents(query, "hybrid", 5)
    assert len(loaded.documents(query)) == 5


def test_rare_words_count_more_than_common_ones(loaded: Library) -> None:
    """The sparse vectors hold only word counts, so Qdrant has to add how rare a word is."""
    from qdrant_client.models import Modifier

    [collection] = loaded.client.get_collections().collections
    sparse = loaded.client.get_collection(collection.name).config.params.sparse_vectors

    assert [settings.modifier for settings in sparse.values()] == [Modifier.IDF]


RUNBOOK = "knowledge/runbooks/late-delivery.md"


@pytest.mark.parametrize(
    ("change", "gone"),
    [
        (lambda lib, patch: lib.edit(RUNBOOK, "Ask the supplier", "Call them"), "Ask the supplier"),
        (lambda lib, patch: (lib.root / RUNBOOK).unlink(), "Ask the supplier"),
        (
            lambda lib, patch: lib.edit("knowledge/sources.toml", "commit-1", "commit-2"),
            "Write them in YAML",
        ),
        (lambda lib, patch: patch.setenv("EMBEDDING_MODEL", "other-embedding"), None),
    ],
    ids=["edited", "deleted", "other-download", "other-model"],
)
def test_changed_file_needs_a_new_load(
    loaded: Library,
    monkeypatch: pytest.MonkeyPatch,
    change: Callable[[Library, pytest.MonkeyPatch], None],
    gone: str | None,
) -> None:
    change(loaded, monkeypatch)
    loaded.embedded.clear()
    loaded.web.asked.clear()

    for mode in MODES:
        with pytest.raises(KNOWN_ERRORS, match="kb load"):
            loaded.kb.search(CODE, mode)
    assert loaded.embedded == [], "it loads the model before it knows that there is nothing"
    assert loaded.web.asked == [], "a search downloads"

    loaded.kb.load()
    assert loaded.documents(CODE)[0] == DIVIDE
    assert gone is None or gone not in "\n".join(loaded.everything())


def test_a_load_leaves_other_collections_alone(loaded: Library) -> None:
    """The eval of another checkout may be using one, and the live test runs beside the real one."""
    before = loaded.everything()
    loaded.edit(RUNBOOK, "supplier", "sender")
    loaded.kb.load()

    loaded.edit(RUNBOOK, "sender", "supplier")

    assert loaded.everything() == before


def test_second_load_repairs_and_doubles_nothing(loaded: Library) -> None:
    """The first one may have been killed half-way."""
    stats = loaded.kb.stats()
    [collection] = loaded.client.get_collections().collections
    points, _ = loaded.client.scroll(collection.name, limit=100)
    loaded.client.delete(collection.name, [point.id for point in points[::2]])
    assert loaded.kb.stats() != stats, "it counts the files, not what is stored"
    loaded.web.asked.clear()

    loaded.kb.load()
    loaded.kb.load()

    assert loaded.kb.stats() == stats
    assert loaded.web.asked == [], "it downloads the pinned files again"


def test_half_loaded_knowledge_is_refused(loaded: Library) -> None:
    [collection] = loaded.client.get_collections().collections
    points, _ = loaded.client.scroll(collection.name, limit=100)
    loaded.client.delete(collection.name, [points[0].id])

    for mode in MODES:
        with pytest.raises(ValueError, match="kb load"):
            loaded.kb.search(CODE, mode)

    loaded.kb.load()
    assert loaded.documents(CODE)[0] == DIVIDE


def test_cut_download_is_not_used(library: Library) -> None:
    library.web.cut = 100

    result = doco("kb", "load")

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit), result.exception
    library.web.cut = 0
    library.kb.load()
    texts = "\n".join(library.everything())
    assert PARAGRAPHS[2] in texts
    assert "Division by zero" in texts


def test_no_results_are_not_an_error(loaded: Library) -> None:
    assert loaded.kb.search("xylophone", "keyword") == []


def test_unreachable_qdrant_is_never_no_results(unreachable: Library) -> None:
    for mode in MODES:
        with pytest.raises(KNOWN_ERRORS, match="Qdrant"):
            unreachable.kb.search(CODE, mode)
    with pytest.raises(ToolError, match="Qdrant"):
        server.call_tool(SEARCH, {"incident_id": INCIDENT_ID, "query": CODE})


# The commands


def test_kb_stats_counts_what_is_loaded(library: Library) -> None:
    assert doco("kb", "stats").exit_code == 1  # nothing yet

    assert doco("kb", "load").exit_code == 0
    result = doco("kb", "stats")

    assert result.exit_code == 0, result.stderr
    assert json.loads(result.stdout) == {"sources": library.kb.stats()}


@pytest.mark.parametrize("source", ["runbooks", "incidents"])
def test_kb_stats_fails_when_a_source_is_empty(library: Library, source: str) -> None:
    for path in (library.root / "knowledge" / source).iterdir():
        path.unlink()
    doco("kb", "load")

    result = doco("kb", "stats")

    assert result.exit_code == 1
    sources = json.loads(result.stdout)["sources"]
    assert sources.keys() == SOURCES
    assert [name for name, numbers in sources.items() if not numbers["chunks"]] == [source]


@pytest.mark.parametrize("command", ["load", "stats", "eval"])
def test_kb_commands_explain_an_unreachable_qdrant(unreachable: Library, command: str) -> None:
    unreachable.ask((CODE, DIVIDE))

    assert_one_line_error(doco("kb", command), "Qdrant")


def test_kb_eval_scores_every_mode(loaded: Library) -> None:
    questions = [
        (CODE, DIVIDE),
        (PARAPHRASE, LATE),
        ("Compare the copies", REPEATED),
        # Every word of it leads to another document, and the right one comes after the first five.
        ("file arrives hours", REFUNDS),
    ]
    loaded.ask(*questions)
    hits = {
        mode: sum(document in loaded.documents(text, mode, 5) for text, document in questions)
        for mode in MODES
    }
    assert REFUNDS in loaded.documents("file arrives hours", "dense", 100)
    assert REFUNDS not in loaded.documents("file arrives hours", "dense", 5)
    assert hits["keyword"] == 2

    result = doco("kb", "eval")

    assert result.exit_code == 0, result.stderr
    assert json.loads(result.stdout) == {
        "questions": 4,
        "draft": True,
        **{mode: {"hit_at_5": hits[mode] / 4, "hits": hits[mode]} for mode in MODES},
    }


def test_reviewed_questions_are_no_draft(loaded: Library) -> None:
    loaded.ask((CODE, DIVIDE), first_line="# Reviewed by the owner")

    assert loaded.kb.evaluate()["draft"] is False


@pytest.mark.parametrize(
    "document",
    [
        ("runbooks", "missing"),
        ("incidents", "late-delivery"),  # there is only a runbook with this name
        ("spark_errors", "INTERNAL_ERROR"),
        ("wiki", "late-delivery"),
    ],
    ids=["missing", "other-source", "left-out", "no-source"],
)
def test_kb_eval_refuses_a_question_without_its_document(
    loaded: Library, document: tuple[str, str]
) -> None:
    """It could never be found, so it would only lower the score."""
    loaded.ask((CODE, DIVIDE), (PARAPHRASE, document))

    assert_one_line_error(doco("kb", "eval"), document[1])


def test_kb_eval_refuses_an_empty_list(loaded: Library) -> None:
    loaded.ask()

    assert_one_line_error(doco("kb", "eval"), "question")


# The tool


def test_search_tool_is_read_only_and_names_its_sources(
    loaded: Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_API_KEY", FAKE_SECRET)
    loaded.edit(RUNBOOK, "supplier", FAKE_SECRET)
    loaded.kb.load()

    [tool] = [tool for tool in server.list_tools() if tool.name == SEARCH]
    assert tool.annotations is not None
    assert tool.annotations.read_only_hint is True
    assert list(tool.input_schema["properties"]) == ["incident_id", "query"]
    assert set(tool.input_schema["required"]) == {"incident_id", "query"}

    text = server.call_tool(SEARCH, {"incident_id": INCIDENT_ID, "query": PARAPHRASE})
    first = loaded.kb.search(PARAPHRASE)[0]
    assert text.startswith(f"{first.source} | {first.title} | {first.url}\n")
    assert "The file arrives hours after the run." in text
    assert "Ask the" in text
    assert FAKE_SECRET not in text


def test_search_tool_without_a_match_says_so(shelf: Shelf) -> None:
    shelf.found = []

    assert server.call_tool(SEARCH, {"incident_id": INCIDENT_ID, "query": "x"}).strip()


# The agent


def hit(number: int, text: str) -> SimpleNamespace:
    return SimpleNamespace(
        source="runbooks",
        document=f"hit-{number}",
        title=f"Hit number {number}",
        url=f"https://example.com/{number}",
        text=text,
    )


def long_hits() -> list[SimpleNamespace]:
    return [hit(number, f"KNOWN {number} " + "advice " * 210) for number in range(1, 6)]


def assert_five_short_hits(text: str) -> None:
    starts = [text.index(f"runbooks | Hit number {number} | ") for number in range(1, 6)]
    assert starts[0] == 0
    ends = [*starts[1:], len(text)]
    # 480 characters, and an empty line between two.
    assert all(end - start <= 482 for start, end in zip(starts, ends, strict=True))


class Shelf:
    """Stands in for the search: what it finds, and what it was asked."""

    def __init__(self) -> None:
        self.found: list[SimpleNamespace] | Exception = [hit(1, "KNOWN: look at the source")]
        self.queries: list[str] = []

    def search(self, query: str, mode: str = "hybrid", limit: int = 5) -> list[SimpleNamespace]:
        assert (mode, limit) == ("hybrid", 5)
        self.queries.append(query)
        if isinstance(self.found, Exception):
            raise self.found
        return self.found


@pytest.fixture
def shelf(monkeypatch: pytest.MonkeyPatch) -> Shelf:
    fake = Shelf()
    monkeypatch.setattr(importlib.import_module("pipelinedoco.knowledge"), "search", fake.search)
    return fake


@pytest.fixture
def rag(monkeypatch: pytest.MonkeyPatch) -> None:
    """`Agent.run` starts a healing that may search."""
    monkeypatch.setitem(test_agent_graph.START, "rag", True)


def evidence_of(values: dict[str, Any]) -> dict[str, str]:
    ids = [item["id"] for item in values["evidence"]]
    assert ids == [f"E{number}" for number in range(1, len(ids) + 1)]
    return {item["tool"]: item["content"] for item in values["evidence"]}


@pytest.mark.usefixtures("rag")
def test_retrieved_text_never_reaches_the_patch_prompt(agent: Agent, shelf: Shelf) -> None:  # noqa: F811
    """Anyone can write a document. It may explain a failure, but not say what to change."""
    shelf.found = [hit(1, f"KNOWN {HOSTILE}"), hit(2, "KNOWN: ask the owner")]

    values, _ = agent.run("propose")

    diagnose, propose = agent.prompts
    outside, _ = split(diagnose.user)
    assert "HOSTILE" not in diagnose.system + outside
    assert "KNOWN" not in diagnose.system + outside
    [shown] = shown_by(diagnose, SEARCH)
    for text in ("HOSTILE 6", "Hit number 1", "https://example.com/2", "KNOWN: ask the owner"):
        assert text in shown
    for text in ("HOSTILE", "KNOWN", "Hit number", "example.com"):
        assert text not in propose.system + propose.user
    assert values["patch"]
    # A reviewer sees what was found, and a diagnosis may cite it.
    assert evidence_of(values).keys() == EVIDENCE_TOOLS | {SEARCH}
    assert SEARCH not in prompts.PATCH_TOOLS


@pytest.mark.usefixtures("rag")
def test_document_alone_proves_no_cause(agent: Agent, shelf: Shelf) -> None:  # noqa: F811
    shelf.found = [hit(1, "duplicates are often a second delivery")]
    values, _ = agent.run("gather")
    document = next(item["id"] for item in values["evidence"] if item["tool"] == SEARCH)
    fact = next(item["id"] for item in values["evidence"] if item["tool"] == "get_run_log")

    for cited, accepted in (([document], False), ([fact], True), ([fact, document], True)):
        agent.replies["diagnose"] = test_agent_graph.DIAGNOSIS | {"evidence_ids": cited}
        values, _ = agent.run("diagnose")
        assert (values["validation"] is None) == accepted, cited


@pytest.mark.usefixtures("rag")
def test_search_asks_for_the_kind_the_node_and_the_start_of_the_error(
    agent: Agent,  # noqa: F811
    shelf: Shelf,
) -> None:
    """The error of a failed test can be a bare count. Its node says what was tested."""
    error = "".join(f"{number:05}" for number in range(1000))
    node = "unique_stg_trips_trip_id"
    agent.incident |= {"failure_kind": "test_failure", "failed_node": node, "error_text": error}

    agent.run("gather")

    assert shelf.queries == [f"test_failure in {node}\n{error[:500]}"]


@pytest.mark.usefixtures("rag")
def test_long_node_is_cut_in_the_search_and_the_error_is_not(agent: Agent, shelf: Shelf) -> None:  # noqa: F811
    error = "e" * 1000
    agent.incident |= {"failed_node": "n" * 1000, "error_text": error}

    agent.run("gather")

    assert shelf.queries == [f"model_error in {'n' * 120}\n{error[:500]}"]


@pytest.mark.usefixtures("rag")
def test_prompt_still_fits_with_five_long_hits(
    agent: Agent,  # noqa: F811
    repo: Path,  # noqa: F811
    shelf: Shelf,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real models and an incident of a usual size. The documents give way, not the facts."""
    for path in (PIPELINE_DIR / "models").rglob("*.*"):
        copy = repo / "pipeline/models" / path.relative_to(PIPELINE_DIR / "models")
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes(path.read_bytes())
    run_git(repo, "add", "--all")
    run_git(repo, "commit", "--quiet", "--message=real models")
    rows = "\n".join(f"{number}, some value, 12.50" for number in range(20))
    added = {f"column_{number}": "DOUBLE" for number in range(4)}
    agent.incident |= {
        "failure_kind": "test_failure",
        "failed_node": "unique_fct_daily_revenue_pickup_date",
        "error_text": f"Got 20 results, configured to fail if != 0\n\n{rows}",
        "schema_diff": {"raw.t": {"added": added, "removed": {}, "type_changed": {}}},
    }
    metrics = [
        {"run_id": run, "model": "fct_daily_revenue", "metric": f"metric_{n}", "total": 1234.5}
        for run in ("run-2", "run-1")
        for n in range(30)
    ]
    monkeypatch.setattr(postgres, "recent_metrics", lambda run_id, runs=5: metrics)
    shelf.found = long_hits()

    values, _ = agent.run("diagnose")

    others = sum(len(text) for tool, text in agent.outputs.items() if tool != SEARCH)
    assert 7100 < others < 8500, "nothing or too much has to give way, so this proves nothing"
    kept = evidence_of(values)
    [prompt] = agent.prompts
    assert len(prompt.system + prompt.user) / 3 < 4500
    for tool in ("get_run_log", "get_schema_diff", "get_model_sql"):
        assert kept[tool] == agent.outputs[tool]
        assert shown_by(prompt, tool) == [kept[tool].strip()]
    assert f"{MODELS}/staging/stg_zones.sql" in kept["get_model_sql"]
    assert "KNOWN 1 advice" in kept[SEARCH]
    assert len(kept[SEARCH]) >= 900
    assert sum(map(len, kept.values())) <= 9_500


@pytest.mark.usefixtures("rag")
def test_five_hits_get_480_characters_each(agent: Agent, shelf: Shelf) -> None:  # noqa: F811
    shelf.found = long_hits()

    kept = evidence_of(agent.run("gather").values)

    assert_five_short_hits(kept[SEARCH])
    assert 2200 <= len(kept[SEARCH]) <= 2410
    for tool in EVIDENCE_TOOLS:  # there is room for everything
        assert kept[tool] == agent.outputs[tool]


@pytest.mark.usefixtures("rag")
@pytest.mark.parametrize("kind", ["model_error", "infrastructure"])
def test_prompt_fits_when_everything_is_long(agent: Agent, shelf: Shelf, kind: str) -> None:  # noqa: F811
    """With infrastructure, the error of the last new run comes on top."""
    agent.change_output = lambda tool, text: text if tool == SEARCH else make_long(text)
    agent.incident["failure_kind"] = kind
    agent.reruns = [{}, {"error_text": "IO Error: could not set lock " + "x < y " * 9000}]
    shelf.found = long_hits()

    values, _ = agent.run("diagnose")

    [prompt] = agent.prompts
    assert len(prompt.system + prompt.user) / 3 < 4500
    kept = evidence_of(values)
    retried = {"retry"} if kind == "infrastructure" else set()
    assert kept.keys() == EVIDENCE_TOOLS | {SEARCH} | retried
    assert sum(map(len, kept.values())) <= 9_500
    # The largest prompt of all: the errors of an earlier attempt come on top.
    evidence = [Evidence.model_validate(item) for item in values["evidence"]]
    assert len("".join(prompts.diagnose(evidence, ["e" * 5000]))) / 3 < 4500
    assert "KNOWN 1" in kept[SEARCH]
    assert ERROR in kept["get_run_log"]
    assert FILES[STAGING].strip() in kept["get_model_sql"]


def test_no_rag_never_searches(
    healing: Healing,  # noqa: F811
    store: Store,  # noqa: F811
    shelf: Shelf,
) -> None:
    result = agent_package.heal(INCIDENT_ID, rag=False)

    assert result.outcome == Outcome.PR_OPENED
    assert shelf.queries == []
    assert {name for name, _ in healing.agent.calls} == EVIDENCE_TOOLS
    assert all("KNOWN" not in prompt.user for prompt in healing.agent.prompts)


def test_heal_searches_unless_told_otherwise(
    healing: Healing,  # noqa: F811
    store: Store,  # noqa: F811
    shelf: Shelf,
) -> None:
    result = agent_package.heal(INCIDENT_ID)

    assert result.outcome == Outcome.PR_OPENED
    assert len(shelf.queries) == 1
    assert SEARCH in {item.tool for item in agent_package.evidence(INCIDENT_ID)}


@pytest.mark.parametrize(
    "error", [ConnectionError("Qdrant is gone"), ValueError("run `doco kb load`")]
)
def test_failed_search_does_not_break_a_heal(
    healing: Healing,  # noqa: F811
    store: Store,  # noqa: F811
    shelf: Shelf,
    error: Exception,
) -> None:
    shelf.found = error

    result = agent_package.heal(INCIDENT_ID)

    assert (result.outcome, result.attempts) == (Outcome.PR_OPENED, 1)
    assert len(shelf.queries) == 1
    # The eval reads this to tell a search that failed from one that found nothing.
    assert {item.tool for item in agent_package.evidence(INCIDENT_ID)} == EVIDENCE_TOOLS


# The eval


class Outage:
    """Decides when the search of an eval fails, and with what."""

    def __init__(self) -> None:
        self.error: Exception = ConnectionError("Qdrant does not answer")
        self.now: Callable[[], bool] = lambda: False


@pytest.fixture
def outage() -> Outage:
    return Outage()


@pytest.fixture
def rag_world(world: World, outage: Outage, monkeypatch: pytest.MonkeyPatch) -> World:  # noqa: F811
    """The eval of test_evaluation, with a search that works until the outage."""

    def search(query: str, *args: Any, **kwargs: Any) -> list[SimpleNamespace]:
        world.events.append("search")
        assert query.strip()
        if outage.now():
            raise outage.error
        return [hit(1, "KNOWN")]

    def evidence(incident_id: str) -> list[Evidence]:
        return [*world.evidence(incident_id), Evidence(id="E2", tool=SEARCH, content="KNOWN")]

    monkeypatch.setattr(importlib.import_module("pipelinedoco.knowledge"), "search", search)
    monkeypatch.setattr(agent_package, "evidence", evidence)
    return world


def test_rag_eval_tries_the_search_before_each_case(rag_world: World) -> None:
    rag_world.undetected = {("F06", 1)}  # no incident, so there is no evidence either

    full = finished(evaluation.run_eval("smoke", "rag"))

    assert (full.variant, full.cases) == ("rag", 5)
    assert [options for _, options in rag_world.heals] == [{"rag": True}] * 4
    events = " ".join(event.split()[0] for event in rag_world.events)
    assert events.startswith("search reset"), "it prepares an eval that cannot run"
    assert len(re.findall(r"search (?:healthy )?apply", events)) == 5


@pytest.mark.parametrize(
    "error",
    [
        ConnectionError("Qdrant does not answer"),
        ValueError("nothing is loaded, run `doco kb load`"),
        FileNotFoundError("error-conditions.json"),
        RuntimeError("no model"),
    ],
    ids=["unreachable", "not-loaded", "no-files", "no-model"],
)
def test_rag_eval_starts_only_when_a_search_works(
    rag_world: World, outage: Outage, error: Exception
) -> None:
    before = rag_world.owner()
    outage.now, outage.error = lambda: True, error

    with pytest.raises(ValueError, match="knowledge base") as refused:
        evaluation.run_eval("smoke", "rag")

    assert str(error) in str(refused.value)
    assert (rag_world.tried(), rag_world.heals, rag_world.reports()) == ([], [], [])
    assert rag_world.owner() == before


def test_rag_eval_stops_when_qdrant_goes_away_between_cases(
    rag_world: World, outage: Outage
) -> None:
    before = rag_world.owner()
    outage.now = lambda: len(rag_world.heals) == 2

    stop = stopped(evaluation.run_eval("smoke", "rag"))

    assert (stop.done, sorted(stop.missing)) == (2, sorted(SMOKE[2:]))
    assert "knowledge base" in stop.reason
    assert "Qdrant does not answer" in stop.reason
    assert rag_world.tried() == ["F02-2", "F03-1"]
    assert rag_world.reports() == []
    assert rag_world.owner() == before

    outage.now = lambda: False
    rag_world.heals.clear()
    finished(evaluation.run_eval("smoke", "rag"))
    assert rag_world.healed() == SMOKE[2:]


def test_search_that_fails_inside_a_case_is_no_result(
    rag_world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The agent goes on without documents, and the case would count as one with them."""
    with_documents = agent_package.evidence

    def evidence(incident_id: str) -> list[Evidence]:
        failed = rag_world.incidents[incident_id] == SMOKE[1]
        return (rag_world.evidence if failed else with_documents)(incident_id)

    monkeypatch.setattr(agent_package, "evidence", evidence)

    stop = stopped(evaluation.run_eval("smoke", "rag"))

    assert (stop.done, sorted(stop.missing)) == (1, sorted(SMOKE[1:]))
    assert "knowledge base" in stop.reason
    assert [(r.fault, r.seed) for r in rag_world.saved()] == SMOKE[:1]
    assert rag_world.reports() == []


def test_no_rag_eval_needs_no_knowledge_base(rag_world: World, outage: Outage) -> None:
    outage.now = lambda: True

    assert finished(run_smoke()).variant == "no-rag"

    assert "search" not in rag_world.events


# With the real model and the real Qdrant


@pytest.mark.live
def test_real_model_and_qdrant(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """In a collection of its own, which goes away again. The model is already in data/models."""
    knowledge = importlib.import_module("pipelinedoco.knowledge")
    qdrant = importlib.import_module("pipelinedoco.adapters.qdrant")
    write_library(tmp_path)
    (tmp_path / "data").mkdir()
    (tmp_path / "data/models").symlink_to(REAL_REPO / "data/models")
    monkeypatch.setattr(warehouse, "REPO", tmp_path)
    monkeypatch.setattr(urllib.request, "urlopen", Web().urlopen)
    monkeypatch.setenv("EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5")
    monkeypatch.setenv("QDRANT_URL", os.environ.get("QDRANT_URL") or "http://localhost:6333")
    getattr(qdrant.client, "cache_clear", lambda: None)()  # of a test without Qdrant
    client = qdrant.client()

    def collections() -> set[str]:
        return {collection.name for collection in client.get_collections().collections}

    before = collections()
    try:
        knowledge.load()
        assert len(collections() - before) == 1
        assert {name for name, n in knowledge.stats().items() if n["chunks"]} == SOURCES

        def documents(query: str, mode: str, limit: int) -> list[tuple[str, str]]:
            return [(h.source, h.document) for h in knowledge.search(query, mode, limit)]

        meaning = "our partner sent the data long after the job had finished"
        assert documents(f"[{CODE}] in line 3", "keyword", 5)[0] == DIVIDE
        assert documents(meaning, "dense", 5)[0] == LATE
        assert {DIVIDE, LATE} <= set(documents(f"{CODE}. {meaning}", "hybrid", 5))
    finally:
        for name in collections() - before:
            client.delete_collection(name)
    assert collections() == before


@pytest.mark.live
def test_downloaded_sources_have_no_injected_names(injected: set[tuple[str, str]]) -> None:
    """We did not write them, so ordinary words and numbers are fine. The invented names are not."""
    files = [path for path in (REAL_REPO / "data/knowledge").rglob("*") if path.is_file()]
    assert len(files) > 20, "run `doco kb load` first"
    names = {pair for pair in injected if pair[0] in ("new_name", "format")}
    names |= {("new_name", name) for name, _ in faults.NEW_COLUMNS}
    patterns = [SHOWN_AS[key].format(re.escape(value)) for key, value in sorted(names)]

    leaks = {path.name: found(patterns, path.read_text()) for path in files}

    assert {name: words for name, words in leaks.items() if words} == {}
