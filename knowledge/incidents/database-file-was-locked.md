Draft, needs owner review

# Database file was locked by another process

## What was seen

Invented example. The nightly run failed after two seconds with an IO Error about a lock on the DuckDB file. No model had started.

## Cause

An analyst had left a notebook open with a writing connection to the same file.

## What was done

Solved by waiting. The notebook was closed, and the unchanged run passed at the next attempt.

## What was learned

If nothing ran at all, look at the environment first and not at the models. Analysts now work on a read-only copy of the file.
