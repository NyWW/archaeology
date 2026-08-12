"""Backfill per-commit line churn for a chosen set of commits.

This is split out from git_ingest for a performance reason, not an
organisational one. Counting changed lines requires `git log --numstat`, which
needs blob *contents*; the clone is partial (--filter=blob:none), so every
commit measured costs a lazy fetch over the network -- about 0.87s, measured
over a real 2,500-commit run (see MEASURED_RATE). Across pandas' full history
that is ~10 hours. Across the few thousand candidates that survive selection it
is well under an hour, which is why nothing calls this on everything.

Run it after candidate selection, on the candidates only:

    python -m archaeology.ingest.churn --repo repos/pandas --limit 20
    ... | python -m archaeology.ingest.churn --repo repos/pandas --stdin
"""

from __future__ import annotations

import argparse
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from archaeology import db
from archaeology.ingest.git_ingest import RS, repo_slug, run_git

_NUMSTAT_FORMAT = f"{RS}%H"

# Windows caps a command line at ~32k characters and a full sha costs 41 of
# them, so ~800 candidates would not fit in one invocation. Chunking also gives
# somewhere to report progress from, which matters when the run takes minutes.
CHUNK_SIZE = 100

# Commits per second, measured end to end over the 2,500-candidate run on
# 2026-08-08 (~38 min). It is network latency, not compute, so it will drift
# with the connection -- it is only ever used to print an estimate. An earlier
# guess of 2.5/s (0.4s per commit) was off by ~2.7x; if a run reports a rate far
# from this, update the number here rather than leaving the estimate lying.
MEASURED_RATE = 1.15


@dataclass(slots=True)
class FileStat:
    path: str
    insertions: int | None  # None for binary files, which git reports as "-"
    deletions: int | None


@dataclass(slots=True)
class CommitStats:
    sha: str
    files: list[FileStat] = field(default_factory=list)

    @property
    def insertions(self) -> int:
        return sum(f.insertions or 0 for f in self.files)

    @property
    def deletions(self) -> int:
        return sum(f.deletions or 0 for f in self.files)


def parse_numstat(raw: str) -> Iterator[CommitStats]:
    """Parse `git log --numstat` output.

    Each record is a sha line followed by zero or more "<ins>\\t<del>\\t<path>"
    lines. Merge commits produce no file lines, since git omits diffs for them
    by default, and legitimately measure as zero churn.
    """
    for record in raw.split(RS):
        lines = record.splitlines()
        if not lines or not lines[0].strip():
            continue
        stats = CommitStats(sha=lines[0].strip())
        for line in lines[1:]:
            parts = line.split("\t")
            if len(parts) != 3:
                continue
            ins, dels, path = parts
            stats.files.append(
                FileStat(
                    path=path,
                    insertions=None if ins == "-" else int(ins),
                    deletions=None if dels == "-" else int(dels),
                )
            )
        yield stats


def unmeasured_shas(
    conn: sqlite3.Connection, repo: str, limit: int | None = None
) -> list[str]:
    """Commits whose churn is still NULL, newest first."""
    sql = (
        "SELECT sha FROM commits WHERE repo = ? AND insertions IS NULL "
        "ORDER BY committed_date DESC"
    )
    params: tuple[object, ...] = (repo,)
    if limit is not None:
        sql += " LIMIT ?"
        params = (repo, limit)
    return [row["sha"] for row in conn.execute(sql, params)]


def candidate_shas(conn: sqlite3.Connection, repo: str) -> list[str]:
    """Live eval candidates still missing churn -- the intended workload."""
    return [
        row["sha"]
        for row in conn.execute(
            "SELECT cd.sha FROM candidates cd "
            "JOIN commits c ON c.repo = cd.repo AND c.sha = cd.sha "
            "WHERE cd.repo = ? AND cd.dropped IS NULL AND c.insertions IS NULL "
            "ORDER BY c.committed_date DESC",
            (repo,),
        )
    ]


def measure(repo: Path, shas: Sequence[str]) -> list[CommitStats]:
    """Measure one chunk of commits. --no-walk stops git traversing ancestors."""
    raw = run_git(
        repo,
        "log",
        "--no-walk",
        f"--format={_NUMSTAT_FORMAT}",
        "--numstat",
        "--no-renames",
        *shas,
    )
    return list(parse_numstat(raw))


def store(conn: sqlite3.Connection, slug: str, stats: Iterable[CommitStats]) -> int:
    """Write measured churn back over the NULL placeholders."""
    stats = list(stats)
    with conn:
        conn.executemany(
            "UPDATE commits SET insertions = ?, deletions = ?, files_changed = ? "
            "WHERE repo = ? AND sha = ?",
            [(s.insertions, s.deletions, len(s.files), slug, s.sha) for s in stats],
        )
        # git_ingest already wrote these paths with NULL counts, so REPLACE
        # rather than IGNORE -- the whole point is to overwrite them.
        conn.executemany(
            "INSERT OR REPLACE INTO commit_files VALUES (?,?,?,?,?)",
            [
                (slug, s.sha, f.path, f.insertions, f.deletions)
                for s in stats
                for f in s.files
            ],
        )
    return len(stats)


def backfill(
    repo: Path, conn: sqlite3.Connection, slug: str, shas: Sequence[str]
) -> int:
    """Measure and store churn for `shas`, in chunks, reporting progress.

    Each chunk is committed before the next begins, so an interrupted run keeps
    everything it already paid for -- worth having when the network is what makes
    this slow.
    """
    if not shas:
        print("nothing to measure")
        return 0

    total = len(shas)
    print(
        f"measuring churn for {total:,} commits "
        f"(expect ~{total / MEASURED_RATE / 60:.1f} min at {MEASURED_RATE} commits/s)"
    )

    done = 0
    started = time.monotonic()
    for i in range(0, total, CHUNK_SIZE):
        chunk = shas[i : i + CHUNK_SIZE]
        done += store(conn, slug, measure(repo, chunk))
        elapsed = time.monotonic() - started
        rate = done / elapsed if elapsed else 0
        print(f"  {done:,}/{total:,}  ({rate:.1f} commits/s)", flush=True)

    return done


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path, help="path to a local clone")
    parser.add_argument("--db", type=Path, default=db.DEFAULT_DB_PATH)
    parser.add_argument("--name", help="repo slug; defaults to origin's owner/name")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--stdin", action="store_true", help="read shas to measure, one per line"
    )
    source.add_argument(
        "--limit", type=int, help="measure N still-unmeasured commits (for smoke tests)"
    )
    source.add_argument(
        "--candidates", action="store_true", help="measure all live eval candidates"
    )
    args = parser.parse_args()

    if not (args.repo / ".git").exists():
        print(f"error: {args.repo} is not a git repository", file=sys.stderr)
        return 1

    slug = args.name or repo_slug(args.repo)
    conn = db.connect(args.db)
    try:
        if args.stdin:
            # PowerShell pipes UTF-8 with a BOM. Left alone it rides along on the
            # first sha and git rejects it as an ambiguous revision.
            shas = [
                stripped
                for line in sys.stdin
                if (stripped := line.strip().lstrip("﻿"))
            ]
        elif args.candidates:
            shas = candidate_shas(conn, slug)
        else:
            shas = unmeasured_shas(conn, slug, args.limit)

        try:
            measured = backfill(args.repo, conn, slug, shas)
        except subprocess.CalledProcessError as exc:
            # Almost always a failed lazy fetch: the network went away mid-run.
            print(f"\ngit failed: {exc.stderr.strip()}", file=sys.stderr)
            print("progress so far is committed; re-run to continue", file=sys.stderr)
            return 1

        remaining = len(unmeasured_shas(conn, slug))
        print(f"\nmeasured {measured:,} commits; {remaining:,} still unmeasured")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
