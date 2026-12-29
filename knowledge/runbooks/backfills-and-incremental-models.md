Draft, needs owner review

# Backfills and incremental models

## Symptoms

An incremental table lacks old rows or repeats them. Its totals differ from a complete rebuild. A new column is empty for all older rows, or old rows still follow the old logic.

## Check first

Count rows per day in the incremental table and in its parent, and list the days that differ.

Then check how far back the raw data goes. If raw keeps only 90 days, a full refresh deletes everything older, and nobody can bring it back.

## Likely causes

- The filter takes only rows newer than the newest `ordered_at`, so orders that arrive late are skipped for good.
- There is no `unique_key`, so each rerun adds the same rows again.
- The logic changed, but the old rows were never rebuilt.
- `unique_key` is set, but the new batch itself has duplicates.

## Repair

Filter by load time, look back a few days, and set `unique_key` so that repeated rows are replaced:

```sql
{% if is_incremental() %}
where loaded_at >= (
  select coalesce(max(loaded_at), timestamp '1900-01-01')
         - interval 3 day
  from {{ this }})
{% endif %}
```

Old gaps need one rebuild: `dbt build --full-refresh --select "fct_orders+"`. Run it on a copy first and compare each day.

## Do not

- Do not run a full refresh when the raw history is incomplete.
- Do not delete old days before the replacement is ready and checked.
- Do not backfill while the scheduled job runs. Only one process at a time can write to a DuckDB file.

## Ask the owner when

The rebuild needs history that raw no longer has, or it will change figures that were already published. Ask for a new delivery of the old days, and agree on when the figures change.
