Draft, needs owner review

# Late source data: wait and rerun

## Symptoms

The newest day is empty or much too small. A freshness check fails, or DuckDB reports `IO Error: No files found that match the pattern`. Older days and other sources look normal.

## Check first

Compare the newest day with the same weekday of earlier weeks, not only with yesterday:

```sql
select loaded_at::date as load_day,
       count(*) as row_count,
       max(loaded_at) as last_load
from raw.orders
group by 1 order by 1 desc limit 15
```

Then check at what time this delivery normally arrives. Before that time it is not late.

## Likely causes

- The delivery is delayed, or its load is still running.
- The job that produces the file failed on the sender's side.
- The file has a new name or folder. Waiting never solves this one.
- The day was really quiet, for example a public holiday.

## Repair

If the delivery is only late, change no code. Keep yesterday's tables and try again later, with growing pauses and a fixed limit, such as three attempts in two hours. When the data is there:

```
dbt source freshness --select "source:shop"
dbt build --select "source:shop+"
```

Afterwards, check that the row count of the new day is normal. A file can arrive incomplete.

## Do not

- Do not relax the freshness limit to silence the alarm.
- Do not fill the gap with zeros or with a copy of yesterday.
- Do not retry errors that cannot clear by themselves: bad syntax, a missing column, or a failed test on a complete delivery.

## Ask the owner when

The retry limit is reached, the name or schedule of the file has changed, or the file came but is far too small. Ask if the delivery is complete, and when the rest will come.
