"""Choose which commits become raw material for eval questions.

Selection runs in two stages because the useful signals have wildly different
costs. Stage one uses only what git_ingest already stored -- subject line, file
paths, file counts, PR linkage -- and narrows ~41k commits to a few thousand for
free. Stage two applies the diff-size rule, which needs churn measured by
ingest.churn at ~0.87s per commit, so it runs *after* stage one has cut the set
down to something affordable.

    python -m archaeology.evalset.select --limit 2500
    python -m archaeology.ingest.churn --repo repos/pandas --candidates
    python -m archaeology.evalset.select --prune

Target is ~2,500 candidates to yield ~800 eval items: roughly 40% survive
question generation and the answerability check downstream.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import re
import sqlite3
import sys
from typing import NamedTuple

from archaeology import db

# A commit is worth asking "why?" about only if it embodies a decision. These
# prefixes mark changes that are mechanical, generated, or purely cosmetic --
# whatever question you generate from them has no interesting answer.
MECHANICAL_PREFIXES = (
    "Merge%", "Bump%", "DEPS:%", "STY:%", "TYP:%", "CLN:%",
    "RLS:%", "DOC:%", "Revert%", "Backport%",
)

# Wide enough to carry a decision, narrow enough to be about one thing. Applied
# to insertions+deletions in stage two.
MIN_CHURN = 5
MAX_CHURN = 200

# Above this, a commit is a sweep rather than a decision. Cheap proxy for the
# churn rule, usable in stage one because file counts come from tree diffs.
MAX_FILES = 10

_TAG = re.compile(r"^([A-Z]{2,5}):")
_PR_REF = re.compile(r"\(#\d+\)")
_NON_WORD = re.compile(r"[^a-z0-9 ]+")

# Stage one: everything decidable without touching blob contents.
#
# The 'pandas/%' prefix and MECHANICAL_PREFIXES above encode pandas' conventions,
# so this query is the one piece that does not yet generalise to another repo --
# Django writes "Fixed #12345 --", Conventional Commits writes "fix:". Making
# these per-repo config is deliberately deferred until the pipeline works once.
FREE_FILTER = f"""
    SELECT sha, subject, pr_number, committed_date, committed_ts
    FROM commits
    WHERE repo = ?
      AND is_merge = 0
      AND pr_number IS NOT NULL
      AND files_changed BETWEEN 1 AND {MAX_FILES}
      -- Touches real source, not only docs or tests. A docs-only change usually
      -- explains itself in the doc text, so retrieval gets the answer handed to it.
      AND EXISTS (
          SELECT 1 FROM commit_files f
          WHERE f.repo = commits.repo AND f.sha = commits.sha
            AND f.path LIKE 'pandas/%'
            AND (f.path LIKE '%.py' OR f.path LIKE '%.pyx')
            AND f.path NOT LIKE '%/tests/%'
      )
      {"".join(f"AND subject NOT LIKE '{p}' " for p in MECHANICAL_PREFIXES)}
"""


def parse_tag(subject: str) -> str | None:
    """'BUG: fix thing (#123)' -> 'BUG'. None for untagged commits."""
    match = _TAG.match(subject)
    return match.group(1) if match else None


def normalize_subject(subject: str) -> str:
    """Collapse a subject to a form that makes near-duplicates compare equal.

    pandas backports fixes, so the same change lands twice with subjects that
    differ only by tag and PR reference. Left in, those pairs straddle the
    dev/test split and leak the answer across it.
    """
    text = _TAG.sub("", subject).lower()
    text = _PR_REF.sub("", text)
    text = _NON_WORD.sub(" ", text)
    return " ".join(text.split())


def _rank(sha: str, seed: str) -> str:
    """Stable pseudo-random ordering key.

    Hashing beats random.sample here because it depends on nothing but the sha:
    re-running selection picks the same commits, so a partly-measured candidate
    set stays valid instead of being silently replaced.
    """
    return hashlib.md5(f"{seed}:{sha}".encode()).hexdigest()


class SelectionCounts(NamedTuple):
    """Every step of the stage-one funnel.

    Returned as a whole rather than as a couple of numbers because the schema
    comment at db.py:86-89 asks for the funnel to stay inspectable, and a caller
    that only gets a total cannot tell a fresh selection from a repeat one.
    """

    passed_filters: int  # survived FREE_FILTER
    collapsed: int  # near-duplicate subjects merged away
    chosen: int  # survived the --limit cut; rows *attempted*
    inserted: int  # rows actually written -- 0 when re-running the same seed


def _sort_key(row: sqlite3.Row) -> tuple[bool, int, str]:
    """Chronological order, oldest first, with a deterministic tie-break.

    Sorts on the unix timestamp rather than `committed_date`: the ISO string
    carries the committer's own UTC offset, so comparing text compares wall
    clocks across zones and can invert two commits by up to 26 hours -- long
    enough to keep a same-day backport instead of the original.

    NULL timestamps sort last (the leading bool) so an unparseable record cannot
    win the "earliest" slot by defaulting to the epoch. The sha breaks exact
    ties, so re-running picks the same row instead of whatever order SQLite
    happened to return.
    """
    ts = row["committed_ts"]
    return (ts is None, ts or 0, row["sha"])


def select_candidates(
    conn: sqlite3.Connection, repo: str, limit: int, seed: str = "archaeology"
) -> SelectionCounts:
    """Run stage one."""
    rows = conn.execute(FREE_FILTER, (repo,)).fetchall()
    print(f"  {len(rows):,} commits pass the free filters")

    # Keep the earliest commit for each normalized subject: for a backport pair
    # that is the original, which is the one whose PR holds the real discussion.
    by_subject: dict[str, sqlite3.Row] = {}
    for row in sorted(rows, key=_sort_key):
        by_subject.setdefault(normalize_subject(row["subject"]), row)
    duplicates = len(rows) - len(by_subject)
    print(f"  {len(by_subject):,} after collapsing {duplicates:,} near-duplicates")

    # Each sha's rank is stable, but membership in the top `limit` is not: if the
    # commit pool grows, new shas interleave, and since the INSERT never deletes,
    # `candidates` can end up holding more than `limit` rows. Live totals come
    # from report(), not from this number.
    chosen = sorted(by_subject.values(), key=lambda r: _rank(r["sha"], seed))[:limit]
    today = dt.date.today().isoformat()

    # total_changes counts rows modified on this connection, so bracketing just
    # the executemany gives the number OR IGNORE actually wrote -- the count
    # len(chosen) cannot supply, since it includes rows already present.
    before = conn.total_changes
    with conn:
        conn.executemany(
            "INSERT OR IGNORE INTO candidates "
            "(repo, sha, pr_number, tag, selected_at) VALUES (?,?,?,?,?)",
            [
                (repo, r["sha"], r["pr_number"], parse_tag(r["subject"]), today)
                for r in chosen
            ],
        )
        inserted = conn.total_changes - before
        db.set_meta(conn, "candidate_seed", seed)

    return SelectionCounts(
        passed_filters=len(rows),
        collapsed=duplicates,
        chosen=len(chosen),
        inserted=inserted,
    )


def prune_by_churn(conn: sqlite3.Connection, repo: str) -> dict[str, int]:
    """Run stage two: drop candidates whose diff is too small or too sprawling.

    Requires ingest.churn to have measured them. Anything still unmeasured is
    left alone rather than dropped -- an unmeasured commit is not a bad one.
    """
    rules = {
        f"churn<{MIN_CHURN}": f"(c.insertions + c.deletions) < {MIN_CHURN}",
        f"churn>{MAX_CHURN}": f"(c.insertions + c.deletions) > {MAX_CHURN}",
    }
    dropped = {}
    with conn:
        for reason, condition in rules.items():
            cursor = conn.execute(
                f"""UPDATE candidates SET dropped = ?
                    WHERE repo = ? AND dropped IS NULL AND sha IN (
                        SELECT c.sha FROM commits c
                        WHERE c.repo = candidates.repo AND c.sha = candidates.sha
                          AND c.insertions IS NOT NULL AND {condition}
                    )""",
                (reason, repo),
            )
            dropped[reason] = cursor.rowcount
    return dropped


def report(conn: sqlite3.Connection, repo: str) -> None:
    live = conn.execute(
        "SELECT COUNT(*) FROM candidates WHERE repo = ? AND dropped IS NULL", (repo,)
    ).fetchone()[0]
    unmeasured = conn.execute(
        "SELECT COUNT(*) FROM candidates cd "
        "JOIN commits c ON c.repo = cd.repo AND c.sha = cd.sha "
        "WHERE cd.repo = ? AND cd.dropped IS NULL AND c.insertions IS NULL",
        (repo,),
    ).fetchone()[0]

    print(f"\n{live:,} live candidates for {repo} ({unmeasured:,} still unmeasured)")
    rows = conn.execute(
        "SELECT COALESCE(tag,'(none)') AS tag, COUNT(*) AS n FROM candidates "
        "WHERE repo = ? AND dropped IS NULL GROUP BY tag ORDER BY n DESC LIMIT 8",
        (repo,),
    ).fetchall()
    for row in rows:
        print(f"  {row['tag']:<10}{row['n']:>7,}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=db.DEFAULT_DB_PATH)
    parser.add_argument("--limit", type=int, default=2500, help="candidates to select")
    parser.add_argument("--seed", default="archaeology", help="changes which are picked")
    parser.add_argument("--repo-name", help="repo slug; inferred when only one exists")
    parser.add_argument(
        "--prune", action="store_true", help="stage two: apply the diff-size rule"
    )
    args = parser.parse_args()

    conn = db.connect(args.db)
    try:
        try:
            repo = args.repo_name or db.default_repo(conn)
        except LookupError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1

        if args.prune:
            for reason, n in prune_by_churn(conn, repo).items():
                print(f"  dropped {n:,} for {reason}")
        else:
            counts = select_candidates(conn, repo, args.limit, args.seed)
            print(f"  {counts.chosen:,} selected, {counts.inserted:,} newly written")
        report(conn, repo)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
