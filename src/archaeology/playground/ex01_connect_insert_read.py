"""Exercise 1 — open a database, put a row in, get it back out.

Everything in `db.py` and `select.py` sits on these four moves. Do them once by
hand here and the real code stops being opaque.

    python -m archaeology.playground.ex01_connect_insert_read

Fill in the functions below, in order. Each one has a note on the concept it
exercises and the line in the real code where you have already seen it. Run the
module after each; `check()` at the bottom will tell you what is still wrong.

Delete data/playground.db whenever you want to start clean.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from archaeology import db

# Beside the real corpus, in a directory git already ignores. Never corpus.db.
PLAYGROUND_DB = db.PROJECT_ROOT / "data" / "playground.db"

# Deliberately a different shape from `commits` so you are not tempted to
# copy-paste: one row per note you leave yourself.
SCHEMA = """
CREATE TABLE IF NOT EXISTS notes (
    id      INTEGER PRIMARY KEY,
    topic   TEXT NOT NULL,
    body    TEXT NOT NULL,
    rating  INTEGER
);
"""

INSERT_SQL = """
INSERT INTO notes (topic, body, rating) 
VALUES(?,?,?)
"""

GET_SQL = """
SELECT * FROM notes 
WHERE id = ?
"""


def connect(db_path: Path = PLAYGROUND_DB) -> sqlite3.Connection:
    """Open (creating if absent) the playground DB with the schema applied.

    Three things to do, all of which `db.connect` does too (db.py:109-120):

    1. Make sure the parent directory exists -- sqlite3 creates the *file* but
       not the folder above it, and errors out if the folder is missing.
    2. Open the connection. A path that does not exist yet is not an error;
       sqlite3 creates an empty database. That is convenient and also the reason
       a typo'd path fails silently instead of loudly.
    3. Set `row_factory` so rows come back addressable by column name, then run
       SCHEMA. Note `executescript` rather than `execute`: `execute` runs exactly
       one statement, `executescript` runs a semicolon-separated batch.

    Return the open connection -- opening and closing are the caller's job here,
    the same split the real modules use.
    """
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    conn.executescript(SCHEMA)
    return conn


def add_note(conn: sqlite3.Connection, topic: str, body: str, rating: int | None) -> int :
    """Insert one note. Return the id sqlite assigned it.

    Points to get right:

    - Pass the values as *bound parameters* (`?` placeholders plus a tuple), not
      by building the SQL string with an f-string. select.py:109 does this; the
      f-strings in FREE_FILTER are the exception, and only safe because those are
      constants you wrote.
    - `id` is `INTEGER PRIMARY KEY`, which in sqlite means it auto-assigns. Leave
      it out of the INSERT and read it back off the cursor afterwards -- look for
      an attribute on the object `conn.execute(...)` returns.
    - Wrap the write in `with conn:` so it commits. Remember this is the
      *transaction* manager, not a close -- the connection is still open after
      the block (select.py:123).

    Try it once *without* `with conn:`, then run the module a second time and see
    whether the row survived. That failure is worth seeing once.
    """
    with conn:
        cur = conn.execute(INSERT_SQL, (topic, body, rating))
        if cur.lastrowid is not None:

            return cur.lastrowid
        else:
            raise RuntimeError("failed to insert.")
    


def get_note(conn: sqlite3.Connection, note_id: int) -> sqlite3.Row | None:
    """Fetch one note by id, or None when there is no such row.

    - `fetchone()` returns None past the end of the results, which is exactly the
      "no such row" case -- no need to test separately.
    - Careful with the parameter tuple: `(note_id)` is just an int in parentheses.
      The trailing comma in `(note_id,)` is what makes it a 1-tuple.
    - The returned Row supports both `row[0]` and `row["topic"]`, but only
      because you set `row_factory` in `connect`. Without it you get a plain
      tuple and `row["topic"]` raises.
    """

    return conn.execute(GET_SQL, (note_id,)).fetchone()


def notes_by_topic(conn: sqlite3.Connection, topic: str) -> list[sqlite3.Row]:
    """All notes on a topic, newest id first.

    `fetchall()` gives you a list; ordering is *never* guaranteed unless you
    write ORDER BY, no matter what order the inserts happened in.
    """


    return conn.execute("SELECT * FROM notes WHERE topic = ? ORDER BY id desc", (topic,)).fetchall()


def check() -> None:
    """Runs the exercise end to end and reports the first thing that is wrong."""
    # Each run starts from nothing. The -wal/-shm siblings only exist if you
    # turned on WAL mode; a stale one left by a crashed run would make the fresh
    # database unreadable, so they go too.
    for suffix in ("", "-wal", "-shm"):
        Path(str(PLAYGROUND_DB) + suffix).unlink(missing_ok=True)

    conn = connect()
    try:
        assert conn.row_factory is sqlite3.Row, "row_factory is not set"

        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        )}
        assert "notes" in tables, f"schema not applied; tables = {tables}"

        first = add_note(conn, "sqlite", "bound params use ?", 5)
        second = add_note(conn, "sqlite", "with conn: is a transaction", 4)
        other = add_note(conn, "git", "blob:none clones fetch lazily", None)
        assert len({first, second, other}) == 3, "ids repeat; is sqlite assigning them?"

        row = get_note(conn, first)
        assert row is not None, f"note {first} came back as None"
        assert row["body"] == "bound params use ?", f"wrong row: {tuple(row)}"
        assert row["rating"] == 5

        assert get_note(conn, 9999) is None, "a missing id should give None"

        unrated = get_note(conn, other)
        assert unrated is not None, f"note {other} came back as None"
        assert unrated["rating"] is None, "NULL should read back as None, not 0"

        found = notes_by_topic(conn, "sqlite")
        assert len(found) == 2, f"expected 2 sqlite notes, got {len(found)}"
        assert [r["id"] for r in found] == [second, first], "ORDER BY id DESC?"
        assert notes_by_topic(conn, "nothing") == [], "no matches should be []"
    finally:
        conn.close()

    # Reopening proves the writes were committed, not just visible in-process.
    conn = connect()
    try:
        n = conn.execute("SELECT COUNT(*) FROM notes").fetchone()[0]
        assert n == 3, f"{n} notes survived the reconnect, expected 3 -- committed?"
    finally:
        conn.close()

    print(f"exercise 1 passed; db at {PLAYGROUND_DB}")


if __name__ == "__main__":
    check()
