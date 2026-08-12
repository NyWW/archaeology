"""SQLite corpus store.

One file holds everything ingested: git history now, GitHub PRs and the
generated eval set later. Nothing here is expensive to rebuild -- if the schema
changes, deleting data/corpus.db and re-ingesting is the intended workflow.

Every row that describes repository content carries a `repo` slug
("pandas-dev/pandas"). Only one repo is in use today, and the eval design
deliberately keeps it that way while retrieval is being tuned -- recall@k is
measured against a fixed corpus, so adding a second repo mid-project would move
the numbers for reasons unrelated to the retriever. The column exists anyway
because retrofitting a key into a populated schema is the expensive kind of
change, and scoping queries by it now costs nothing.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "corpus.db"

SCHEMA = """
-- One row per ingested clone. Replaces what was a single 'git_repo_path' key in
-- meta, which a second ingest would have silently overwritten.
CREATE TABLE IF NOT EXISTS repos (
    repo         TEXT PRIMARY KEY,  -- "pandas-dev/pandas"
    local_path   TEXT NOT NULL,
    ingested_at  TEXT NOT NULL
);

-- One row per commit. Diffs are deliberately NOT stored: they are large, and
-- the clone can produce one on demand via `git show`. Only the commits that
-- survive candidate filtering get their diffs cached, later.
CREATE TABLE IF NOT EXISTS commits (
    repo            TEXT NOT NULL,
    sha             TEXT NOT NULL,
    subject         TEXT NOT NULL,   -- first line, split out for cheap filtering
    message         TEXT NOT NULL,   -- full raw body
    author_name     TEXT,
    author_email    TEXT,
    authored_date   TEXT,            -- ISO 8601
    committed_date  TEXT,

    -- Unix epoch for committed_date. The ISO strings carry each committer's own
    -- UTC offset, so comparing them as text compares wall clocks in different
    -- zones and can order two commits wrongly by up to 26 hours. Anything that
    -- needs chronological order sorts on this instead. authored_date has the
    -- same weakness and no epoch twin, because nothing sorts by it yet.
    committed_ts    INTEGER,

    parent_count    INTEGER NOT NULL,
    is_merge        INTEGER NOT NULL,
    pr_number       INTEGER,         -- join key to GitHub data; NULL if unparseable

    -- NULL means "not measured yet", which is NOT the same as zero. Counting
    -- changed lines needs blob *contents*, and the clone is partial
    -- (--filter=blob:none), so every commit measured costs a network round-trip
    -- (~0.87s measured). Full history that way is ~10 hours, so only candidates
    -- that survive selection get backfilled -- see ingest/churn.py.
    insertions      INTEGER,
    deletions       INTEGER,

    -- Always known: it comes from a tree diff, which needs no blob contents.
    files_changed   INTEGER NOT NULL DEFAULT 0,

    -- Composite rather than sha alone. Git shas are content-addressed and so
    -- effectively unique, but a fork shares them with its upstream, and with a
    -- bare sha key the second ingest would vanish into INSERT OR IGNORE without
    -- a word.
    PRIMARY KEY (repo, sha)
);

-- These indexes exist so candidate selection is a SQL query rather than another
-- walk over history. Each leads with repo, since every query is repo-scoped.
CREATE INDEX IF NOT EXISTS idx_commits_pr   ON commits(repo, pr_number);
CREATE INDEX IF NOT EXISTS idx_commits_date ON commits(repo, committed_ts);
CREATE INDEX IF NOT EXISTS idx_commits_size ON commits(repo, insertions, deletions);

-- The commit graph, one row per parent edge. `ordinal` preserves git's order and
-- is 1-based to match git's own ^1/^2 notation: parent 1 is the branch the merge
-- was made on, parent 2 is what was merged in, which is what first-parent history
-- depends on. A root commit has no parents and so contributes no rows.
--
-- No foreign key to `commits` on purpose. A shallow clone or a graft leaves edges
-- pointing at objects that were never ingested, and an FK would turn that ordinary
-- data quirk into an ingest failure.
CREATE TABLE IF NOT EXISTS commit_parents (
    repo        TEXT NOT NULL,
    child_sha   TEXT NOT NULL,
    parent_sha  TEXT NOT NULL,
    ordinal     INTEGER NOT NULL,
    PRIMARY KEY (repo, child_sha, ordinal)
);

-- Walking the graph backwards -- "what was built on top of this commit?"
CREATE INDEX IF NOT EXISTS idx_parents_reverse ON commit_parents(repo, parent_sha);

-- "This reverts commit <sha>", parsed out of message bodies. Free, since the
-- messages are already stored, and it answers a question similarity cannot:
-- has a change like this one caused problems before?
--
-- Only git's exact machine-written line is matched. The fuzzy Revert "<subject>"
-- form is deliberately not handled: pandas backports mean subjects are not
-- unique, so matching on one would invent edges. git_ingest reports how many
-- Revert commits produced no edge, which is the evidence for whether that
-- fallback is worth building.
CREATE TABLE IF NOT EXISTS commit_reverts (
    repo          TEXT NOT NULL,
    sha           TEXT NOT NULL,  -- the commit doing the reverting
    reverted_sha  TEXT NOT NULL,  -- its target; may not be a row in `commits`
    PRIMARY KEY (repo, sha, reverted_sha)
);

-- Indexed on the target, because "was this commit ever reverted?" is the
-- question the table exists to answer.
CREATE INDEX IF NOT EXISTS idx_reverts_target ON commit_reverts(repo, reverted_sha);

-- Per-file churn. insertions/deletions are NULL either because the file is
-- binary (git reports "-") or because nothing has measured this commit yet.
CREATE TABLE IF NOT EXISTS commit_files (
    repo        TEXT NOT NULL,
    sha         TEXT NOT NULL,
    path        TEXT NOT NULL,
    insertions  INTEGER,
    deletions   INTEGER,
    PRIMARY KEY (repo, sha, path)
);

CREATE INDEX IF NOT EXISTS idx_files_path ON commit_files(repo, path);

-- Commits chosen as raw material for eval questions. Rows are never deleted:
-- once a candidate fails a later gate it keeps its row and gains a `dropped`
-- reason, so the funnel from 41k commits down to a few hundred eval items stays
-- inspectable instead of being a number nobody can account for.
CREATE TABLE IF NOT EXISTS candidates (
    repo         TEXT NOT NULL,
    sha          TEXT NOT NULL,
    pr_number    INTEGER NOT NULL,
    tag          TEXT,           -- 'BUG', 'PERF', ... parsed from the subject
    selected_at  TEXT NOT NULL,  -- ISO date; makes re-selections traceable
    dropped      TEXT,           -- NULL while live, else why it was discarded
    PRIMARY KEY (repo, sha)
);

CREATE INDEX IF NOT EXISTS idx_candidates_live ON candidates(repo, dropped);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);
"""


def connect(db_path: Path | str = DEFAULT_DB_PATH) -> sqlite3.Connection:
    """Open the corpus, creating the file and schema if absent."""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    # WAL keeps reads working while a long ingest is writing.
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.executescript(SCHEMA)
    return conn


def register_repo(conn: sqlite3.Connection, repo: str, local_path: Path | str) -> None:
    """Record a clone, refreshing local_path in case it moved between runs."""
    import datetime as dt

    conn.execute(
        "INSERT INTO repos (repo, local_path, ingested_at) VALUES (?,?,?) "
        "ON CONFLICT(repo) DO UPDATE SET "
        "local_path = excluded.local_path, ingested_at = excluded.ingested_at",
        (repo, str(local_path), dt.datetime.now().isoformat(timespec="seconds")),
    )


def list_repos(conn: sqlite3.Connection) -> list[str]:
    return [row["repo"] for row in conn.execute("SELECT repo FROM repos ORDER BY repo")]


def default_repo(conn: sqlite3.Connection) -> str:
    """The repo to work on when the caller did not name one.

    Unambiguous only while exactly one repo is ingested. Raising past that point
    is deliberate: silently picking one would produce eval numbers measured
    against a corpus nobody chose.
    """
    repos = list_repos(conn)
    if not repos:
        raise LookupError("no repos ingested yet -- run archaeology.ingest.git_ingest")
    if len(repos) > 1:
        raise LookupError(f"several repos ingested, pass --repo-name: {', '.join(repos)}")
    return repos[0]


def set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def get_meta(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else None
