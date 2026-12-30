"""The labelled incidents that the triage models learn from and are tested on.

`projects.py` breaks real dbt projects and records the errors. This module adds noise, cleans
the text, and splits the examples so that no test example resembles a training example.
"""

import hashlib
import json
import os
import random
import re
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from itertools import combinations, product
from pathlib import Path
from typing import Any, Literal

from pipelinedoco.adapters.warehouse import DATA, REPO
from pipelinedoco.core.contracts import RelationDiff, TriageAction, TriageExample
from pipelinedoco.triage import text

DATASET = REPO / "evals" / "triage" / "dataset.jsonl"
SEED = 42
NEAR = 0.9  # Jaccard similarity of two texts from which they count as the same
PER_CELL = 4  # test examples per fault, or per fault and project
WORKERS = 2  # one project each, about 250 MB
TIMEOUT_SECONDS = 3600

LABELS: dict[str, TriageAction] = {
    "F01": "fix",
    "F02": "fix",
    "F03": "fix",
    "F04": "fix",
    "F05": "retry",
    "F06": "fix",
    "F07": "escalate",
    "F08": "escalate",
    "F09": "escalate",
    "F10": "escalate",
    "F11": "escalate",
    "F12": "retry",
}
UNSEEN_PROJECT = "taxi"
UNSEEN_FAULTS = ("F04", "F09")
type Split = Literal["train", "seen", "unseen_project", "unseen_fault_types"]
type Record = dict[str, Any]


# ---- noise ----------------------------------------------------------------------------------

LOG_LINES = (
    "Running with dbt=1.12.8",
    "Registered adapter: duckdb=1.12.0",
    "Found 9 models, 28 data tests, 3 sources",
    "Concurrency: 4 threads (target='prod')",
    "Failure in scheduled job nightly_build, attempt 1 of 1",
    "Finished running 9 table models, 28 data tests in 0 hours 0 minutes and 4.1 seconds",
    "Completed with 1 error, 0 partial successes, and 0 warnings:",
    "Done. PASS=20 WARN=0 ERROR=1 SKIP=7 TOTAL=28",
)

# How other engines say the same. {a} is the name or value in the real message, {b} a suggestion.
WORDINGS: tuple[tuple[re.Pattern[str], tuple[str, ...]], ...] = (
    (
        re.compile(
            r"Binder Error:.*?column (?:named )?\"(?P<a>[^\"]+)\""
            r"(?:.*?bindings:[^\"]*\"(?P<b>[^\"]+)\")?",
            re.S,
        ),
        (
            'column "{a}" does not exist\nHINT: Perhaps you meant to reference the column "{b}".',
            "Unrecognized name: {a}; Did you mean {b}? at [14:9]",
            "000904 (42000): SQL compilation error: error line 14 at position 8\n"
            "invalid identifier '{a}'",
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with "
            "name `{a}` cannot be resolved. Did you mean one of the following? [`{b}`]. "
            "SQLSTATE: 42703",
        ),
    ),
    (
        re.compile(r"Conversion Error:.*?(?:string|format:) ['\"](?P<a>[^'\"\n]*)['\"]", re.S),
        (
            'invalid input syntax for type numeric: "{a}"',
            "Bad double value: {a}",
            "100038 (22018): Numeric value '{a}' is not recognized",
            "[CAST_INVALID_INPUT] The value '{a}' of the type \"STRING\" cannot be cast to "
            '"DOUBLE" because it is malformed. SQLSTATE: 22018',
        ),
    ),
    (
        re.compile(r"Binder Error: (?:No function matches|Cannot|Could not).*", re.S),
        (
            "function sum(character varying) does not exist\nHINT: No function matches the given "
            "name and argument types. You might need to add explicit type casts.",
            "No matching signature for operator * for argument types: STRING, FLOAT64 at [14:9]",
            "001044 (42P13): SQL compilation error: Invalid argument types for function",
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve the expression due to data "
            "type mismatch: the left and right operands have incompatible types. SQLSTATE: 42K09",
        ),
    ),
    (
        re.compile(r"(No files found|has not arrived|too small|No magic).*", re.S),
        (
            'could not open file "/landing/day.csv" for reading: No such file or directory',
            "Not found: Uris gs://landing/day.parquet: matched no files",
            "253006: File doesn't exist: ['/landing/day.parquet']",
            "[PATH_NOT_FOUND] Path does not exist: s3://landing/day.parquet. SQLSTATE: 42K03",
        ),
    ),
    (
        re.compile(r"Could not set lock.*", re.S),
        (
            "canceling statement due to lock timeout",
            "Transaction is aborted due to concurrent update against table",
            "000625 (57014): Statement was aborted because the number of waiters for this lock "
            "exceeds the limit",
            "[DELTA_CONCURRENT_APPEND] ConcurrentAppendException: Files were added by a "
            "concurrent update. Please try the operation again. SQLSTATE: 2D521",
        ),
    ),
    (
        re.compile(
            r"(refused|timed out|timeout|reset by peer|50[234]|429|closed the conn).*", re.S
        ),
        (
            "server closed the connection unexpectedly\nThis probably means the server terminated "
            "abnormally before or while processing the request.",
            "503 GET https://bigquery.googleapis.com/bigquery/v2: The service is currently "
            "unavailable.",
            "250001 (08001): Failed to connect to DB: No connection to backend after 3 attempts",
            "[TEMPORARILY_UNAVAILABLE] The service is taking too long to process your request. "
            "Please try again later",
        ),
    ),
)


def _rewritten(error: str, rng: random.Random) -> str:
    """The same failure in the wording of another engine, or the error itself if we know none."""
    for pattern, wordings in WORDINGS:
        if match := pattern.search(error):
            names = {"a": "x", "b": "y"} | {k: v for k, v in match.groupdict().items() if v}
            start = error.split("\n", 1)[0] + "\n  " if error.startswith("Runtime Error in") else ""
            return start + rng.choice(wordings).format(**names)
    return error


def _with_noise(record: Record, rng: random.Random) -> tuple[str, bool]:
    """What a log collector could have made of the error, and whether we changed its wording."""
    original = error = record["error_text"]
    if rng.random() < 0.6:  # only some errors have another wording: about 30% of all examples
        error = _rewritten(error, rng)
    rewritten = error != original
    body, mark, others = error.partition(text.ALSO_FAILED)
    if rng.random() < 0.3 and len(body) > 90:
        body = body[: rng.randint(len(body) // 2, len(body))].rsplit(" ", 1)[0]
    dbt_failed = record["failure_kind"] in ("model_error", "test_failure")
    if rng.random() < 0.3 and not mark and dbt_failed:
        nodes = [node for node in record["nodes"] if node != record["failed_node"]]
        others = ", ".join(rng.sample(nodes, min(len(nodes), rng.randint(1, 5))))
    if rng.random() < 0.3:
        clock = f"{rng.randint(0, 23):02}:{rng.randint(0, 59):02}:{rng.randint(0, 59):02}"
        lines = [*rng.sample(LOG_LINES, rng.randint(1, 3)), *body.split("\n")]
        body = "\n".join(f"{clock}  {line}" for line in lines)
    return body + (text.ALSO_FAILED + others if others else ""), rewritten


# ---- groups and splits ----------------------------------------------------------------------


def _words(value: str) -> frozenset[str]:
    return frozenset(value.split())


def _near(one: frozenset[str], other: frozenset[str]) -> bool:
    small, large = sorted((len(one), len(other)))
    if small < NEAR * large:  # cannot reach the limit
        return False
    return len(one & other) >= NEAR * len(one | other)


def _groups(texts: Iterable[str]) -> dict[str, str]:
    """Text -> group. Texts that are linked by near-duplicates share one."""
    distinct = sorted(set(texts))
    words = [_words(value) for value in distinct]
    parent = list(range(len(distinct)))

    def root(n: int) -> int:
        while parent[n] != n:
            n = parent[n]
        return n

    for a, b in combinations(range(len(distinct)), 2):
        if _near(words[a], words[b]):
            low, high = sorted((root(a), root(b)))
            parent[high] = low
    return {value: f"g{root(n):04}" for n, value in enumerate(distinct)}


def _example(record: Record, seed: int) -> TriageExample:
    name = f"{record['project']}-{record['fault']}-{record['variant']:02}"
    error, rewritten = _with_noise(record, random.Random(f"{seed}:{name}"))  # noqa: S311
    diff = record["schema_diff"]
    example = TriageExample(
        id=name,
        project=record["project"],
        fault=record["fault"],
        variant=record["variant"],
        split="train",
        label=LABELS[record["fault"]],
        failure_kind=record["failure_kind"],
        failed_node=record["failed_node"],
        error_text=error,
        schema_diff=None if diff is None else {k: RelationDiff(**v) for k, v in diff.items()},
        text="",
        group="",
        rewritten=rewritten,
    )
    cleaned = text.clean(example.failure_kind, example.failed_node, error, example.schema_diff)
    return example.model_copy(update={"text": cleaned})


def _held_out(examples: list[TriageExample], rng: random.Random) -> set[str]:
    """Groups that leave training for the `seen` split: enough for 4 examples of each fault."""
    held: set[str] = set()
    for fault in sorted({e.fault for e in examples}):
        sizes = Counter(e.group for e in examples if e.fault == fault)
        # A large group is the usual form of a fault, and training needs that one.
        small = [name for name in sorted(sizes) if sizes[name] * 4 <= sizes.total()]
        rng.shuffle(small)
        for name in small:
            if sum(sizes[g] for g in held) >= PER_CELL:
                break
            held.add(name)
    return held


def split(records: Iterable[Record], seed: int = SEED) -> tuple[list[TriageExample], int]:
    """All examples with their split, and how many test candidates resembled a training example."""
    everything = [_example(record, seed) for record in records]
    groups = _groups(e.text for e in everything)
    everything = [e.model_copy(update={"group": groups[e.text]}) for e in everything]

    known = [e for e in everything if e.project != UNSEEN_PROJECT and e.fault not in UNSEEN_FAULTS]
    held = _held_out(known, random.Random(seed))  # noqa: S311
    result = [e for e in known if e.group not in held]
    owner: dict[str, Split] = {e.group: "train" for e in result}
    dropped = 0

    def take(name: Split, candidates: list[TriageExample], cell: Callable[..., object]) -> None:
        """At most 4 examples per cell, from groups that no other split has."""
        nonlocal dropped
        taken: Counter[object] = Counter()
        for e in candidates:
            if owner.get(e.group, name) != name:
                dropped += owner[e.group] == "train"
            elif taken[cell(e)] < PER_CELL:
                taken[cell(e)] += 1
                owner[e.group] = name
                result.append(e.model_copy(update={"split": name}))

    take("seen", [e for e in known if e.group in held], lambda e: e.fault)
    taxi = [e for e in everything if e.project == UNSEEN_PROJECT and e.fault not in UNSEEN_FAULTS]
    take("unseen_project", taxi, lambda e: e.fault)
    unseen = [e for e in everything if e.project != UNSEEN_PROJECT and e.fault in UNSEEN_FAULTS]
    take("unseen_fault_types", unseen, lambda e: (e.fault, e.project))
    return sorted(result, key=lambda e: e.id), dropped


def leakage(examples: Iterable[TriageExample]) -> list[str]:
    """Every way in which a test example, or something like it, is in the training data."""
    examples = list(examples)
    found = []
    splits, texts = defaultdict(set), defaultdict(set)
    for e in examples:
        splits[e.id].add(e.split)
        texts["train" if e.split == "train" else "test"].add(e.text)
        if e.split == "train" and (e.project == UNSEEN_PROJECT or e.fault in UNSEEN_FAULTS):
            found.append(f"{e.id} is in train")
    found += [f"{name} is in {', '.join(sorted(s))}" for name, s in splits.items() if len(s) > 1]
    train, test = ([(t, _words(t)) for t in sorted(texts[name])] for name in ("train", "test"))
    ids = {(e.split == "train", e.text): e.id for e in examples}
    found += [
        f"{ids[False, b]} is a near-duplicate of {ids[True, a]} in train"
        for (a, one), (b, other) in product(train, test)
        if _near(one, other)
    ]
    return found


# ---- build, load and stats ------------------------------------------------------------------


def _archive(folder: Path, url: str, sha256: str) -> Path:
    """The pinned archive, downloaded once. A file with another content is refused."""
    path = folder / f"{sha256[:16]}.tar.gz"
    if not path.exists():
        folder.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(url, timeout=60) as response:  # noqa: S310 - fixed https URL
            data = response.read()
        part = path.with_name(path.name + ".part")
        part.write_bytes(data)
        part.rename(path)
    if hashlib.sha256(path.read_bytes()).hexdigest() != sha256:
        raise OSError(f"{path} does not have the pinned content, delete it and try again")
    return path


def _unpacked(archive: Path, folder: Path) -> Path:
    with tarfile.open(archive) as tar:
        tar.extractall(folder, filter="data")
    return next(folder.iterdir())


def _raw(name: str, folder: Path) -> list[Record]:
    """The real errors of one project, from its own child process."""
    from pipelinedoco.triage.dataset.projects import DBT_UTILS, PROJECTS

    project = PROJECTS[name]
    out = folder / f"{name}.jsonl"
    with tempfile.TemporaryDirectory(prefix="triage-") as temporary:
        home = Path(temporary)
        source = REPO
        if project.url:
            source = _unpacked(_archive(folder, project.url, project.sha256), home / "source")
        utils = _unpacked(_archive(folder, *DBT_UTILS), home / "utils")
        (home / "work").mkdir()
        code = "import sys; from pipelinedoco.triage.dataset import projects as p"
        paths = (source / project.folder, utils, home / "work", out)
        process = subprocess.run(  # noqa: S603 - fixed command, our own paths
            [sys.executable, "-I", "-c", f"{code}; p.main(*sys.argv[1:])", name, *map(str, paths)],
            # Other people's Jinja can read variables: no secrets, and a home that disappears.
            env={"PATH": os.defpath, "HOME": str(home), "PYTHONHASHSEED": "0"},
            cwd=home,
            capture_output=True,
            text=True,
            timeout=TIMEOUT_SECONDS,
        )
    if process.returncode:
        raise RuntimeError(f"{name} stopped: {process.stderr.strip()[-6000:]}")
    return [json.loads(line) for line in out.read_text().splitlines()]


def save(examples: Iterable[TriageExample], path: Path = DATASET) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(e.model_dump_json() + "\n" for e in examples))


def load(path: Path | None = None) -> list[TriageExample]:
    path = path or DATASET
    if not path.exists():
        raise FileNotFoundError("No triage dataset: run `doco dataset build` first")
    return [TriageExample.model_validate_json(line) for line in path.read_text().splitlines()]


def _summary(path: Path) -> Path:
    return path.with_name("summary.json")


def write_summary(path: Path, *, candidates: int, dropped: int) -> None:
    """What the file itself does not show. It is small, so it is in git."""
    _summary(path).write_text(json.dumps({"candidates": candidates, "dropped": dropped}) + "\n")


def build(path: Path = DATASET, resume: bool = False) -> dict[str, object]:
    """Break every project, and write the dataset. Takes about 30 minutes.

    `resume` keeps the errors that an earlier build recorded.
    """
    from pipelinedoco.triage.dataset.projects import PROJECTS

    folder = DATA / "triage"
    if not resume:
        for name in PROJECTS:
            for path_ in (folder / f"{name}.jsonl", folder / f"{name}.jsonl.part"):
                path_.unlink(missing_ok=True)

    def records(name: str) -> list[Record]:
        done = folder / f"{name}.jsonl"
        if done.exists():
            return [json.loads(line) for line in done.read_text().splitlines()]
        return _raw(name, folder)

    with ThreadPoolExecutor(WORKERS) as pool:
        found = [record for each in pool.map(records, PROJECTS) for record in each]
    examples, dropped = split(found)
    save(examples, path)
    write_summary(path, candidates=len(found), dropped=dropped)
    return stats(path)


def _pointer(path: Path) -> Path:
    return path.with_name(path.name + ".dvc")


def _md5(path: Path) -> str:
    return hashlib.md5(path.read_bytes(), usedforsecurity=False).hexdigest()


def write_pointer(path: Path) -> None:
    """The file that `dvc add` writes. Git keeps it instead of the dataset."""
    _pointer(path).write_text(
        f"outs:\n- md5: {_md5(path)}\n  size: {path.stat().st_size}\n  hash: md5\n"
        f"  path: {path.name}\n"
    )


def _pinned(path: Path) -> bool:
    """Whether the file is the one that git knows through its .dvc pointer."""
    pointer = _pointer(path)
    found = re.search(r"md5: ([0-9a-f]{32})", pointer.read_text()) if pointer.exists() else None
    return found is not None and found[1] == _md5(path)


def stats(path: Path | None = None) -> dict[str, object]:
    path = path or DATASET
    examples = load(path)
    return {
        "examples": len(examples),
        "by_split": dict(sorted(Counter(e.split for e in examples).items())),
        "distinct_texts": len({e.text for e in examples}),
        "rewritten": sum(e.rewritten for e in examples),
        "dropped": json.loads(_summary(path).read_text())["dropped"],
        "leakage": leakage(examples),
        "matches_dvc": _pinned(path),
    }
