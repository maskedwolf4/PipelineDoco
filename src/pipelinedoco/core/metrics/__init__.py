"""Rules about the numbers of a run. The detector and the sandbox share them."""

from math import fsum

from pipelinedoco.core.contracts import Metric

SAME_TOTAL = 0.005  # half a cent. Clean data: equal, apart from the rounding of a sum


def number(value: float) -> str:
    return f"{value:,.2f}".removesuffix(".00")


def total_differences(metrics: list[Metric]) -> list[str]:
    """Totals of the whole run that the revenue mart does not have as the raw data has them."""
    differences = []
    for name in ("trip_count", "fare_total"):
        raw, mart = (
            [m.value for m in metrics if (m.model, m.metric) == (model, name)]
            for model in ("raw.trips", "fct_daily_revenue")
        )
        # No raw total: the source renamed the fare or sent text, so it cannot be added up.
        # `not <` and not `>=`, so that a total of NaN is a difference as well.
        if raw and not abs(fsum(raw) - fsum(mart)) < SAME_TOTAL:
            differences.append(
                f"{name} is {number(fsum(mart))} in fct_daily_revenue, "
                f"but {number(fsum(raw))} in raw.trips"
            )
    return differences
