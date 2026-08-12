# playground

Exercises for practising the machinery `archaeology` is built on, away from the
real corpus. Nothing here is imported by the package; deleting the whole folder
would leave the pipeline working.

Every exercise writes to `data/playground.db`, which is gitignored and safe to
delete at any time. Deleting it is the reset button — no exercise should ever
touch `data/corpus.db`.

```bash
export PYTHONPATH=/c/dev/archaeology/src        # Git Bash
$env:PYTHONPATH = 'C:\dev\archaeology\src'      # PowerShell

python -m archaeology.playground.ex01_connect_insert_read
```

Each file has a `check()` at the bottom that asserts what the exercise should
produce. Run the module; when `check()` stops raising, the exercise is done.

## Exercises

| file | practises | appears in |
|---|---|---|
| `ex01_connect_insert_read.py` | connect, schema, insert, read back | `db.py:109`, `git_ingest.py:213` |
