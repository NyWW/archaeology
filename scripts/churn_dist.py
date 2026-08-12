"""Look at the churn distribution before committing to --prune.

Answers one question: are MIN_CHURN=5 and MAX_CHURN=200 load-bearing, or are
they bounds that almost nothing touches? Run after ingest.churn --candidates.

    python churn_dist.py

Safe to run while churn is still measuring -- the DB is in WAL mode, so this
reads a consistent snapshot without blocking the writer. Rows not yet measured
are reported separately rather than counted as zero.
"""

from __future__ import annotations

import sqlite3
import sys

from archaeology import db
from archaeology.evalset.select import MAX_CHURN, MIN_CHURN

# Alternative bounds to compare against the ones in select.py. The point is not
# to pick a winner but to see how much the survivor count actually moves.
TRIALS = [(1, 1000), (5, 200), (5, 400), (10, 150), (20, 300), (5, 100)]


def churn_values(conn: sqlite3.Connection, repo: str) -> tuple[list[int], int]:
    """Measured churn per live candidate, plus how many are still unmeasured."""
    rows = conn.execute(
        "SELECT c.insertions + c.deletions AS churn "
        "FROM candidates cd JOIN commits c ON c.repo = cd.repo AND c.sha = cd.sha "
        "WHERE cd.repo = ? AND cd.dropped IS NULL",
        (repo,),
    ).fetchall()
    measured = sorted(r["churn"] for r in rows if r["churn"] is not None)
    return measured, len(rows) - len(measured)


def percentile(values: list[int], pct: float) -> int:
    """Nearest-rank percentile. Exact enough at n=2500, and no numpy needed."""
    index = min(len(values) - 1, int(round(pct / 100 * len(values) + 0.5)) - 1)
    return values[max(0, index)]


def histogram(values: list[int], buckets: list[int]) -> None:
    """Counts per half-open bucket [lo, hi), with the last bucket open-ended."""
    width = max(len(f"{b:,}") for b in buckets) + 1
    for lo, hi in zip(buckets, buckets[1:] + [None]):
        n = sum(1 for v in values if v >= lo and (hi is None or v < hi))
        label = f"{lo:,}+" if hi is None else f"{lo:,}-{hi - 1:,}"
        share = n / len(values) if values else 0
        print(f"  {label:>{width * 2 + 1}}  {n:>5,}  {'#' * int(share * 60)}")


def main() -> int:
    conn = db.connect()
    try:
        try:
            repo = db.default_repo(conn)
        except LookupError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1

        values, unmeasured = churn_values(conn, repo)
        if not values:
            print("nothing measured yet -- let ingest.churn finish a chunk first")
            return 0

        total = len(values) + unmeasured
        print(f"{repo}: {len(values):,} of {total:,} live candidates measured", end="")
        print(f" ({unmeasured:,} still NULL)" if unmeasured else "")

        print("\ndistribution of insertions + deletions")
        for pct in (1, 5, 10, 25, 50, 75, 90, 95, 99):
            print(f"  p{pct:<3} {percentile(values, pct):>7,}")
        print(f"  {'max':<4} {values[-1]:>7,}")

        print("\nshape")
        histogram(values, [0, 5, 10, 25, 50, 100, 200, 400, 1000])

        # The actual question: does moving the bounds move the survivor count?
        print(f"\nsurvivors under different bounds (of {len(values):,} measured)")
        print(f"  {'bounds':>12}  {'kept':>6}  {'%':>5}   dropped low / high")
        for lo, hi in TRIALS:
            low = sum(1 for v in values if v < lo)
            high = sum(1 for v in values if v > hi)
            kept = len(values) - low - high
            mark = "  <- current" if (lo, hi) == (MIN_CHURN, MAX_CHURN) else ""
            print(
                f"  {f'{lo}-{hi}':>12}  {kept:>6,}  {kept / len(values):>5.1%}"
                f"   {low:>5,} / {high:<5,}{mark}"
            )

        # Whether the funnel still lands near the ~800 items the eval set needs.
        # Only a complete run can answer that: during a partial run kept_now is a
        # count of what has been measured so far, and printing a projection off it
        # reads as a forecast while silently understating the real total.
        kept_now = sum(1 for v in values if MIN_CHURN <= v <= MAX_CHURN)
        if unmeasured:
            print(
                f"\ncurrent bounds keep {kept_now:,} of the {len(values):,} measured"
                f" so far -- {unmeasured:,} candidates are still unmeasured, so this"
                f" is a running count, not a projection"
            )
        else:
            # 40% is an assumption, not a measurement: no generation step exists yet.
            print(
                f"\ncurrent bounds keep {kept_now:,}; at an assumed 40% survival"
                f" through generation -> ~{int(kept_now * 0.4):,} eval items"
            )
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
