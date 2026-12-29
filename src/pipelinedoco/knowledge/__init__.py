"""General documents that help to explain a failure, and the search in them.

It reads files only. Nothing that the pipeline or an eval stores can get in.
"""

import hashlib
import json
import os
import re
import shutil
import tomllib
import urllib.request
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, get_args

from pipelinedoco.adapters import qdrant, warehouse

if TYPE_CHECKING:
    from qdrant_client import QdrantClient

Mode = Literal["dense", "keyword", "hybrid"]
SOURCES = ("dbt_docs", "spark_errors", "runbooks", "incidents")
MAX_SECTION_CHARACTERS = 1500
CANDIDATES = 20  # how many hits of each kind the hybrid search merges
NOT_LOADED = "The knowledge is not loaded or its files have changed: run `doco kb load`"
DRAFT = "Draft, needs owner review"
STATUS_LINE = re.compile(rf"\A(?:# )?(?:{DRAFT}|Reviewed by the owner)\n")
FRONT_MATTER = re.compile(r"\A---\n(.*?)\n---\n", re.DOTALL)
CODE_BLOCK = re.compile(r"(^[ \t]*```.*?^[ \t]*```[ \t]*$)", re.DOTALL | re.MULTILINE)
ATTRIBUTES = r"""(?:"[^"]*"|'[^']*'|[^>"'])*"""
# What the pages of the dbt docs contain besides text, and what to put in its place.
MDX = [
    (re.compile(r"^[ \t]*import .*$", re.MULTILINE), ""),
    (re.compile(r"^[ \t]*:::\w*", re.MULTILINE), ""),
    (re.compile(r"""<(?:Constant|Term) \w+=["']([^"']+)["']\s*/>"""), r"\1"),
    (re.compile(r"""<File name=(["'])(.*?)\1>"""), r"\2"),
    # Components start with a capital letter. A name like <filename> is a placeholder and stays.
    (re.compile(rf"</?(?:[A-Z]\w*|a|br|code|details|div|summary)\b{ATTRIBUTES}>"), ""),
    (re.compile(r"!?\[([^\]]+)\]\([^)\s]*\)"), r"\1"),
]


class Hit(NamedTuple):
    """One part of a document."""

    source: str
    document: str
    title: str
    url: str
    text: str


def load() -> dict[str, int]:
    """Download what is missing, embed everything and store it. Returns the chunks per source."""
    sources = _sources()
    for url in [*_pages(sources).values(), sources["spark_errors"]["url"]]:
        _download(url)
    chunks = _chunks()
    name = _collection(chunks)
    with qdrant.readable_errors():
        client = qdrant.client()
        exists = client.collection_exists(name)  # asked first, because embedding takes minutes
        vectors = qdrant.embed([f"{chunk.title}\n{chunk.text}" for chunk in chunks])
        if not exists:
            _create(client, name, dimensions=len(vectors[0][0]))
        _store(client, name, chunks, vectors)
    return _per_source(chunk.source for chunk in chunks)


def stats() -> dict[str, dict[str, int]]:
    """How many documents and chunks of each source are stored."""
    chunks = _chunks()
    name = _collection(chunks)
    with qdrant.readable_errors():
        client = qdrant.client()
        if not client.collection_exists(name):
            raise ValueError(NOT_LOADED)
        points, _ = client.scroll(name, limit=len(chunks), with_payload=["source", "document"])
    stored = [(p.payload["source"], p.payload["document"]) for p in points if p.payload]
    documents = _per_source(source for source, _ in set(stored))
    numbers = _per_source(source for source, _ in stored)
    return {name: {"documents": documents[name], "chunks": numbers[name]} for name in SOURCES}


def search(query: str, mode: Mode = "hybrid", limit: int = 5) -> list[Hit]:
    """The best chunks: by meaning (dense), by exact words (keyword), or both merged.

    Raises ValueError, RuntimeError or OSError when it cannot search.
    """
    from qdrant_client.models import Prefetch, Rrf, RrfQuery

    chunks = _chunks()
    name = _collection(chunks)
    with qdrant.readable_errors():
        client = qdrant.client()
        # A load that was killed half-way leaves fewer points.
        if not client.collection_exists(name) or client.count(name).count != len(chunks):
            raise ValueError(NOT_LOADED)
        [(dense, sparse)] = qdrant.embed([query], query=True)
        if mode == "dense":
            found = client.query_points(name, query=dense, using="dense", limit=limit)
        elif mode == "keyword":
            found = client.query_points(name, query=sparse, using="keyword", limit=limit)
        else:
            candidates = max(limit, CANDIDATES)
            found = client.query_points(
                name,
                prefetch=[
                    Prefetch(query=dense, using="dense", limit=candidates),
                    Prefetch(query=sparse, using="keyword", limit=candidates),
                ],
                query=RrfQuery(rrf=Rrf()),
                limit=limit,
            )
    return [Hit(**point.payload) for point in found.points if point.payload]


def evaluate() -> dict[str, Any]:
    """For how many questions the right document is among the first five hits, for each mode."""
    path = warehouse.REPO / "evals/retrieval_questions.toml"
    text = path.read_text()
    questions = tomllib.loads(text).get("question", [])
    if not questions:
        raise ValueError(f"There is no question in {path}")
    known = {(chunk.source, chunk.document) for chunk in _chunks()}
    wanted = [(question["source"], question["document"]) for question in questions]
    if unknown := [" ".join(pair) for pair in wanted if pair not in known]:
        raise ValueError(f"The questions name unknown documents: {', '.join(unknown)}")
    result: dict[str, Any] = {
        "questions": len(questions),
        "draft": DRAFT in text.partition("\n")[0],
    }
    for mode in get_args(Mode):
        hits = sum(
            document in [(hit.source, hit.document) for hit in search(question["text"], mode)]
            for question, document in zip(questions, wanted, strict=True)
        )
        result[mode] = {"hit_at_5": hits / len(questions), "hits": hits}
    return result


def _per_source(sources: Iterator[str]) -> dict[str, int]:
    counts = Counter(sources)
    return {name: counts[name] for name in SOURCES}  # also the empty ones


def _create(client: "QdrantClient", name: str, dimensions: int) -> None:
    from qdrant_client.models import Distance, Modifier, SparseVectorParams, VectorParams

    client.create_collection(
        name,
        vectors_config={"dense": VectorParams(size=dimensions, distance=Distance.COSINE)},
        # The vectors hold only word counts. Qdrant adds how rare each word is.
        sparse_vectors_config={"keyword": SparseVectorParams(modifier=Modifier.IDF)},
    )


def _store(client: "QdrantClient", name: str, chunks: list[Hit], vectors: list[Any]) -> None:
    from qdrant_client.models import PointStruct

    # The position is the ID, so that a second load replaces and doubles nothing.
    points = [
        PointStruct(id=n, vector={"dense": dense, "keyword": sparse}, payload=chunk._asdict())
        for n, (chunk, (dense, sparse)) in enumerate(zip(chunks, vectors, strict=True))
    ]
    client.upload_points(name, points, wait=True)


def _collection(chunks: list[Hit]) -> str:
    """Another name for other contents or another model, so old ones are never searched."""
    contents = json.dumps([qdrant.model_name(), chunks])
    return f"knowledge-{hashlib.sha256(contents.encode()).hexdigest()[:16]}"


def _sources() -> dict[str, Any]:
    return tomllib.loads((warehouse.REPO / "knowledge/sources.toml").read_text())


def _pages(sources: dict[str, Any]) -> dict[str, str]:
    """The URL of each page of the dbt docs."""
    docs = sources["dbt_docs"]
    return {page.removesuffix(".md"): docs["base_url"] + page for page in docs["pages"]}


def _cached(url: str) -> Path:
    # The whole URL is in the path, so another pinned version is another file.
    return warehouse.REPO / "data/knowledge" / url.removeprefix("https://")


def _download(url: str) -> None:
    path = _cached(url)
    if path.exists():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_name(path.name + ".part")
    with (
        urllib.request.urlopen(url, timeout=30) as response,  # noqa: S310 - https URL of our own file
        part.open("wb") as file,
    ):
        shutil.copyfileobj(response, file)
        expected = response.headers["Content-Length"]
    if str(part.stat().st_size) != expected:
        raise OSError(f"Download of {url} is incomplete, try again")
    os.replace(part, path)


def _downloaded(url: str) -> str:
    try:
        return _cached(url).read_text()
    except FileNotFoundError:
        raise FileNotFoundError(NOT_LOADED) from None


def _chunks() -> list[Hit]:
    """Everything that belongs into the knowledge, from the files as they are now."""
    sources = _sources()
    chunks = []
    for page, url in _pages(sources).items():
        chunks += _page_chunks(page, _downloaded(url))
    url = sources["spark_errors"]["url"]
    chunks += _error_chunks(url, json.loads(_downloaded(url)))
    for source in ("runbooks", "incidents"):
        for path in sorted((warehouse.REPO / "knowledge" / source).glob("*.md")):
            text = STATUS_LINE.sub("", path.read_text())
            heading = re.search(r"^# (.+)", text, re.MULTILINE)
            title = heading[1] if heading else path.stem
            url = str(path.relative_to(warehouse.REPO))
            if source == "runbooks":
                chunks += _section_chunks(source, path.stem, title, url, text)
            else:
                body = text.replace(f"# {title}\n", "", 1).strip()
                chunks.append(Hit(source, path.stem, title, url, body))
    return chunks


def _page_chunks(page: str, text: str) -> list[Hit]:
    front_matter = FRONT_MATTER.match(text)
    title = front_matter and re.search(
        r"""^title:\s*["']?(.+?)["']?\s*$""", front_matter[1], re.MULTILINE
    )
    parts = CODE_BLOCK.split(FRONT_MATTER.sub("", text))
    for number in range(0, len(parts), 2):  # every second part is a code block
        for pattern, replacement in MDX:
            parts[number] = pattern.sub(replacement, parts[number])
    return _section_chunks(
        "dbt_docs",
        page,
        title[1] if title else page,
        f"https://docs.getdbt.com/{page}",  # the site for people, shorter than the pinned file
        "".join(parts),
    )


def _error_chunks(url: str, errors: dict[str, Any]) -> list[Hit]:
    chunks = []
    for name, error in errors.items():
        if name.startswith(("_LEGACY", "INTERNAL")):
            continue
        lines = [*error["message"], f"SQLSTATE {error.get('sqlState', 'unknown')}"]
        for case, details in error.get("subClass", {}).items():
            lines.append(f"{case}: {' '.join(details['message'])}")
        chunks.append(Hit("spark_errors", name, name, url, "\n".join(lines)))
    return chunks


def _section_chunks(source: str, document: str, title: str, url: str, text: str) -> list[Hit]:
    """One chunk for each heading, and more for a long section."""
    sections = [(title, "")]
    in_code = False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            in_code = not in_code
        heading = None if in_code else re.match(r"#+ +(.+)", line)
        if heading:
            sections.append((heading[1], ""))
        else:
            name, body = sections[-1]
            sections[-1] = (name, f"{body}{line}\n")
    return [
        Hit(source, document, title if name == title else f"{title}: {name}", url, part)
        for name, body in sections
        for part in _parts(body)
    ]


def _parts(body: str) -> list[str]:
    """The text in parts of a limited size, cut between paragraphs. A long paragraph stays whole."""
    parts: list[str] = []
    for paragraph in re.split(r"\n\s*\n", body.strip()):
        if parts and len(parts[-1]) + len(paragraph) + 2 <= MAX_SECTION_CHARACTERS:
            parts[-1] += f"\n\n{paragraph}"
        elif paragraph:
            parts.append(paragraph)
    return parts
