"""Walk a local clone's history into the corpus DB.

Two passes over `git log` rather than one. A single pass with the file list
appended to a custom format is faster, but the commit message is variable-length
and contains blank lines, so the parser has to guess where the message ends and
the file block begins. Two passes make both grammars unambiguous, and the whole
thing still runs in seconds.

Deliberately absent: line counts. Both passes here read only commit and tree
objects, so they run entirely offline against a --filter=blob:none clone.
Counting insertions and deletions would need blob *contents*, which such a clone
fetches lazily -- one network round-trip per commit, measured at ~0.4s, or
roughly 4.6 hours across pandas' 41k commits. That cost is deferred to the few
hundred commits that actually need it; see ingest/churn.py.

Usage:
    python -m archaeology.ingest.git_ingest --repo repos/pandas
"""

from __future__ import annotations

import argparse
import re
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

from archaeology import db

# ASCII record/unit separators. Commit messages can contain anything printable,
# including newlines and tabs, so splitting on these is the only safe option.
RS = "\x1e"
US = "\x1f"

_METADATA_FORMAT = f"{RS}%H{US}%an{US}%ae{US}%aI{US}%cI{US}%ct{US}%P{US}%B"
_METADATA_FIELDS = 8
_PATHS_FORMAT = f"{RS}%H"

# GitHub squash-merges leave the PR number in the subject: "BUG: fix thing (#48219)".
_SQUASH_PR = re.compile(r"\(#(\d+)\)")
# Older merge-commit convention: "Merge pull request #48219 from user/branch".
_MERGE_PR = re.compile(r"^Merge pull request #(\d+)\b")

# Trailing "owner/name" of a remote URL, with any .git suffix discarded.
_REMOTE_URL = re.compile(r"[:/]([^/:]+/[^/]+?)(?:\.git)?$")

# The line `git revert` writes into the message it generates. Full 40-hex only:
# an abbreviated sha would need resolving against the object store, which is a
# lookup per match, and git has always written the long form here.
_REVERTS = re.compile(r"This reverts commit ([0-9a-fA-F]{40})")


@dataclass(slots=True)
class CommitMeta:
    sha: str
    author_name: str
    author_email: str
    authored_date: str
    committed_date: str
    committed_ts: int | None
    parents: list[str]  # in git's order; empty for a root commit
    message: str

    @property
    def subject(self) -> str:
        return self.message.split("\n", 1)[0]

    @property
    def parent_count(self) -> int:
        return len(self.parents)

    @property
    def is_merge(self) -> bool:
        return self.parent_count > 1


@dataclass(slots=True)
class CommitPaths:
    """The files a commit touched, without how many lines changed in each."""

    sha: str
    paths: list[str] = field(default_factory=list)


def parse_pr_number(subject: str) -> int | None:
    """Extract the PR that introduced a commit, from its subject line only.

    Deliberately ignores the message body: bodies routinely contain "Closes #123"
    referring to an *issue*, not the PR we want to join against. Scanning the
    whole message would silently attach the wrong number.

    Backports sometimes carry two references ("BUG: fix (#100) (#105)"); the last
    is the PR that actually produced this commit.
    """
    if merge := _MERGE_PR.match(subject):
        return int(merge.group(1))
    if squashes := _SQUASH_PR.findall(subject):
        return int(squashes[-1])
    return None


def parse_reverted_shas(message: str) -> list[str]:
    """Every commit this message says it reverts, in the order they appear.

    `findall`, not `search`: reverting a merge emits one "This reverts commit"
    line per parent, and a revert-of-a-revert quotes the original message, so a
    single body can legitimately name several targets.

    Lowercased and de-duplicated, since a quoted body can repeat a sha and the
    table cannot hold it twice.
    """
    return list(dict.fromkeys(sha.lower() for sha in _REVERTS.findall(message)))


def parse_metadata(raw: str) -> Iterator[CommitMeta]:
    """Parse the output of the metadata pass."""
    for record in raw.split(RS):
        if not record.strip():
            continue
        fields = record.split(US)
        if len(fields) != _METADATA_FIELDS:
            # Shouldn't happen, but a malformed record should not kill the run.
            print(f"  skipping malformed record ({len(fields)} fields)", file=sys.stderr)
            continue
        sha, author_name, author_email, authored, committed, ts, parents, message = fields
        yield CommitMeta(
            sha=sha,
            author_name=author_name,
            author_email=author_email,
            authored_date=authored,
            committed_date=committed,
            # %ct is always digits; guard anyway so one odd record cannot stop a
            # run, and let it land as NULL rather than as a wrong 0.
            committed_ts=int(ts) if ts.isdigit() else None,
            parents=parents.split(),
            message=message.rstrip("\n"),
        )


def parse_paths(raw: str) -> Iterator[CommitPaths]:
    """Parse the output of the --name-only pass.

    Each record is a sha line followed by zero or more path lines. Merge commits
    produce no path lines, since git omits diffs for them by default.
    """
    for record in raw.split(RS):
        lines = record.splitlines()
        if not lines or not lines[0].strip():
            continue
        yield CommitPaths(
            sha=lines[0].strip(),
            paths=[line for line in lines[1:] if line.strip()],
        )


def run_git(repo: Path, *args: str) -> str:
    """Run a git command in `repo` and return stdout.

    core.quotePath=false stops git escaping non-ASCII bytes in paths as \\NNN,
    which would otherwise turn a handful of pandas' test fixture filenames into
    unreadable octal.

    errors="replace" because git history predates consistent UTF-8 discipline;
    a handful of very old commits carry non-UTF-8 bytes in author names.
    """
    result = subprocess.run(
        ["git", "-C", str(repo), "-c", "core.quotePath=false", *args],
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        check=True,
    )
    return result.stdout


def repo_slug(repo: Path) -> str:
    """Derive "owner/name" from the clone's origin remote.

    Falls back to the directory name when there is no origin, so a local-only
    clone still ingests instead of failing. Handles both URL shapes git uses:
    https://github.com/pandas-dev/pandas.git and git@github.com:pandas-dev/pandas.git
    """
    try:
        url = run_git(repo, "remote", "get-url", "origin").strip()
    except subprocess.CalledProcessError:
        return repo.resolve().name
    match = _REMOTE_URL.search(url)
    return match.group(1) if match else repo.resolve().name


@dataclass(slots=True)
class IngestCounts:
    """What one ingest wrote, so main can report a funnel instead of a number."""

    commits: int
    files: int
    parents: int
    reverts: int
    # Commits whose subject starts with "Revert" but whose body held no
    # machine-written "This reverts commit <sha>" line. This is the measurement
    # that decides whether a fuzzy subject-matching fallback is worth building.
    reverts_unlinked: int


def ingest(repo: Path, conn: sqlite3.Connection, slug: str) -> IngestCounts:
    """Ingest all commits from `repo`. Idempotent -- safe to re-run or interrupt."""
    print(f"reading history from {repo} as {slug} ...")

    raw_meta = run_git(repo, "log", "--all", f"--format={_METADATA_FORMAT}")
    metas = list(parse_metadata(raw_meta))
    print(f"  {len(metas):,} commits")

    # --no-renames turns renames into an add/delete pair, which keeps paths clean
    # ("a/{old => new}/f.py" is a pain to parse and we don't need rename tracking).
    raw_paths = run_git(
        repo, "log", "--all", f"--format={_PATHS_FORMAT}", "--name-only", "--no-renames"
    )
    paths_by_sha = {p.sha: p for p in parse_paths(raw_paths)}
    print(f"  {len(paths_by_sha):,} commits with file lists")

    commit_rows = []
    file_rows = []
    parent_rows = []
    revert_rows = []
    reverts_unlinked = 0
    for meta in metas:
        touched = paths_by_sha.get(meta.sha)
        commit_rows.append(
            (
                slug,
                meta.sha,
                meta.subject,
                meta.message,
                meta.author_name,
                meta.author_email,
                meta.authored_date,
                meta.committed_date,
                meta.committed_ts,
                meta.parent_count,
                int(meta.is_merge),
                parse_pr_number(meta.subject),
                None,  # insertions: unmeasured, see module docstring
                None,  # deletions:  unmeasured
                len(touched.paths) if touched else 0,
            )
        )
        if touched:
            file_rows.extend(
                (slug, meta.sha, path, None, None) for path in touched.paths
            )
        # 1-based to match git's ^1/^2, and enumerate over git's own order so
        # first-parent history stays reconstructable.
        parent_rows.extend(
            (slug, meta.sha, parent_sha, ordinal)
            for ordinal, parent_sha in enumerate(meta.parents, 1)
        )
        reverted = parse_reverted_shas(meta.message)
        revert_rows.extend((slug, meta.sha, target) for target in reverted)
        if not reverted and meta.subject.startswith("Revert"):
            reverts_unlinked += 1

    # INSERT OR IGNORE makes the whole ingest idempotent without bookkeeping:
    # re-running after an interrupt simply skips what is already there. It also
    # means a re-run will not clobber churn that churn.py has already backfilled.
    with conn:
        conn.executemany(
            "INSERT OR IGNORE INTO commits VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            commit_rows,
        )
        conn.executemany(
            "INSERT OR IGNORE INTO commit_files VALUES (?,?,?,?,?)", file_rows
        )
        conn.executemany(
            "INSERT OR IGNORE INTO commit_parents VALUES (?,?,?,?)", parent_rows
        )
        conn.executemany(
            "INSERT OR IGNORE INTO commit_reverts VALUES (?,?,?)", revert_rows
        )
        db.register_repo(conn, slug, repo)

    return IngestCounts(
        commits=len(commit_rows),
        files=len(file_rows),
        parents=len(parent_rows),
        reverts=len(revert_rows),
        reverts_unlinked=reverts_unlinked,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path, help="path to a local clone")
    parser.add_argument("--db", type=Path, default=db.DEFAULT_DB_PATH)
    parser.add_argument(
        "--name", help='repo slug to store as; defaults to origin\'s "owner/name"'
    )
    args = parser.parse_args()

    if not (args.repo / ".git").exists():
        print(f"error: {args.repo} is not a git repository", file=sys.stderr)
        return 1

    slug = args.name or repo_slug(args.repo)
    conn = db.connect(args.db)
    try:
        counts = ingest(args.repo, conn, slug)
        total = conn.execute(
            "SELECT COUNT(*) AS n FROM commits WHERE repo = ?", (slug,)
        ).fetchone()["n"]
        # A revert edge can name a commit that is not in this clone at all, so
        # count how many resolve. A low number here would mean the edges are
        # mostly unusable, which is worth knowing before building on them.
        resolved = conn.execute(
            "SELECT COUNT(*) AS n FROM commit_reverts r "
            "JOIN commits c ON c.repo = r.repo AND c.sha = r.reverted_sha "
            "WHERE r.repo = ?",
            (slug,),
        ).fetchone()["n"]

        print(f"\nprocessed {counts.commits:,} commits / {counts.files:,} file rows")
        print(f"  {counts.parents:,} parent edges")
        print(
            f"  {counts.reverts:,} revert edges "
            f"({resolved:,} resolve to an ingested commit); "
            f"{counts.reverts_unlinked:,} Revert commits carried no sha"
        )
        print(f"corpus now holds {total:,} commits for {slug} at {args.db}")
        print("line churn is unmeasured; run archaeology.ingest.churn on candidates")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
