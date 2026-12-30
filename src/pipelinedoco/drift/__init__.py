"""Tells whether recent incidents still look like the ones that the triage models learned from."""

import random
from collections import Counter
from collections.abc import Sequence
from functools import cache
from statistics import quantiles
from typing import Literal

from psycopg.rows import dict_row

from pipelinedoco.adapters import postgres
from pipelinedoco.core.contracts import FailureKind, RelationDiff
from pipelinedoco.triage import dataset, text

Simulated = Literal["none", "shifted"]
SAMPLE = 50
DRAWS = 1000


def _distance(sample: Counter[str], reference: Counter[str]) -> float:
    """Total variation: 0 for the same shares, 1 when nothing is shared."""
    n, m = sample.total(), reference.total()
    return sum(abs(sample[key] / n - reference[key] / m) for key in sample | reference) / 2


def distances(texts: Sequence[str], reference: Sequence[str]) -> dict[str, float]:
    """`mix` compares the kinds of failure and test, `words` everything that a model reads."""

    def mix(texts: Sequence[str]) -> Counter[str]:
        return Counter(one.partition("\nerror: ")[0] for one in texts)

    def words(texts: Sequence[str]) -> Counter[str]:
        return Counter(word for one in texts for word in one.split())

    return {
        "mix": _distance(mix(texts), mix(reference)),
        "words": _distance(words(texts), words(reference)),
    }


def _draw(training: Sequence[str], rng: random.Random) -> tuple[list[str], list[str]]:
    """Some training texts, and the rest."""
    mixed = rng.sample(training, len(training))
    return mixed[:SAMPLE], mixed[SAMPLE:]


@cache
def _limits(training: tuple[str, ...]) -> dict[str, float]:
    """What chance alone exceeds in 1 of 200 draws, for each distance."""
    rng = random.Random("limits")  # noqa: S311 - not a seed of `check`, so its draw is a new one
    draws = [distances(*_draw(training, rng)) for _ in range(DRAWS)]
    return {name: quantiles([draw[name] for draw in draws], n=200)[-1] for name in ("mix", "words")}


def _recent() -> list[str]:
    """The newest incidents, as a triage model reads them. Those of the demo do not count."""
    with postgres.connect() as con, con.cursor(row_factory=dict_row) as cur:
        rows = cur.execute(
            """
            select failure_kind, failed_node, error_text, schema_diff from incidents
            where not exists (select 1 from jobs where jobs.incident_id = incidents.id)
            order by created_at desc limit %s
            """,
            [SAMPLE],
        ).fetchall()
    return [
        text.clean(
            FailureKind(row["failure_kind"]),
            row["failed_node"],
            row["error_text"],
            None
            if row["schema_diff"] is None
            else {name: RelationDiff(**diff) for name, diff in row["schema_diff"].items()},
        )
        for row in rows
    ]


def check(simulate: Simulated | None = None, seed: int = 0) -> dict[str, object]:
    """Compare 50 incidents with the training data. Raises ValueError when there are too few."""
    recent = [] if simulate else _recent()
    if not simulate and len(recent) < SAMPLE:
        raise ValueError(f"A drift check needs {SAMPLE} incidents, there are only {len(recent)}")
    examples = dataset.load()
    training = tuple(one.text for one in examples if one.split == "train")
    reference: Sequence[str] = training
    rng = random.Random(seed)  # noqa: S311 - has to be repeatable
    if simulate == "none":
        recent, reference = _draw(training, rng)
    elif simulate == "shifted":
        unseen = ("unseen_project", "unseen_fault_types")
        recent = rng.sample([one.text for one in examples if one.split in unseen], SAMPLE)
    found, limits = distances(recent, reference), _limits(training)
    return {
        "drift_detected": any(found[name] > limits[name] for name in limits),
        "simulated": simulate,
        "source": "triage dataset" if simulate else "postgres",
        "incidents": len(recent),
        **found,
        "limits": limits,
    }
