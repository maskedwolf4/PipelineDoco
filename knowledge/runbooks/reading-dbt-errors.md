Draft, needs owner review

# Reading dbt errors

## Symptoms

A run ends with one or more lines marked ERROR or FAIL and often many marked SKIP. It is not clear where to begin.

## Check first

Begin with the first ERROR or FAIL. SKIP only means that a parent did not succeed. Note the model, the message and the line number. The same facts are in a file:

```
jq -r '.results[]
  | select(.status == "error" or .status == "fail")
  | .unique_id + ": " + .message' target/run_results.json
```

The line number belongs to the compiled SQL under `target/`, not to the file with Jinja.

## Likely causes

- Compilation Error: Jinja, YAML or a wrong `ref`.
- Parser Error: SQL syntax.
- Binder Error: a column is missing or ambiguous.
- Catalog Error: a table or function does not exist. Often a parent was never built.
- Conversion Error: a value does not fit its type.
- IO Error: a file is missing, or another process has locked the database.
- "Got 12 results, configured to fail if != 0": the SQL works, but 12 rows break a test.

## Repair

Run the compiled query alone and cut it down until the smallest part still fails. Make the change in `models/`, never in `target/`, which the next run overwrites. Then use `dbt retry`, or `dbt build --select "stg_orders+"`.

A locked database needs no code change. Wait until the other process ends, then rerun.

## Do not

- Do not work on skipped models. They run again once their parent succeeds.
- Do not rerun a syntax or column error in the hope that it goes away. The same code on the same data fails again.
- Do not read only the last line of the log. It often shows a consequence.
