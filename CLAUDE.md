# archaeology

Retrieval over a repo's *decision history* — commits, PRs, issues — answering
"why is this code the way it is?" with citations. Corpus: `pandas-dev/pandas`,
cloned to `repos/pandas`. This is a learning project; understanding the system
matters more than shipping it.

## Working agreement

**Claude guides, the user writes the code.** When a change is needed, point at
the file and the concepts it depends on, name the edge cases worth handling, and
review what comes back — do not write the implementation. Explain a term the
first time it appears, and say plainly which claims are measured and which are
assumptions worth checking.

Exceptions the user may grant per-task: mechanical refactors, and anything they
explicitly ask to be written for them.

## Running things

Src-layout, so the package must be on the path. There are no runtime
dependencies yet — stdlib plus shelling out to `git`.

```bash
export PYTHONPATH=/c/dev/archaeology/src        # Git Bash
$env:PYTHONPATH = 'C:\dev\archaeology\src'      # PowerShell

python -m archaeology.ingest.git_ingest --repo repos/pandas   # ~3s, offline
python -m archaeology.evalset.select --limit 2500             # seconds
python -m archaeology.ingest.churn --repo repos/pandas --candidates   # ~38 min, network-bound
python -m archaeology.evalset.select --prune                  # instant
```

## Conventions

**Rebuild, don't migrate.** `data/corpus.db` is regenerable in seconds, so a
schema change means deleting it and re-ingesting. `data/` and `repos/` are
gitignored for the same reason. Never write a migration.

**Every query is repo-scoped.** `commits`, `commit_files`, and `candidates` are
keyed by `(repo, sha)`. A query without a `repo` filter is a bug even while only
one repo is ingested.

**`NULL` is not `0`.** `insertions`/`deletions` are NULL when unmeasured. The
clone is `--filter=blob:none`, so counting lines costs a network round-trip
(~0.87s/commit, measured — ~10 hours to do all 41.5k); only selected candidates
get backfilled by `ingest/churn.py`.

**Cheap signals before expensive ones.** Anything derivable from commit and tree
objects is free and runs over all 41.5k commits. Anything needing blob contents
runs only on the few thousand commits already known to matter.

## Layout

```
src/archaeology/
  db.py                  schema + connection; read this first
  ingest/git_ingest.py   all history, cheaply (no line counts)
  ingest/churn.py        line counts, expensively, on demand
  evalset/select.py      candidate funnel; the only pandas-specific heuristics
tests/test_parsing.py    the pure string->value functions; run with `pytest`
```

`commit_parents` and `commit_reverts` hold the graph edges — parent SHAs in
git's order, and `This reverts commit <sha>` links parsed out of message bodies.
Both are populated by `git_ingest`; nothing reads them yet.
