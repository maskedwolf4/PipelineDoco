Draft, needs owner review

# New category values: a failed accepted_values test

## Symptoms

An `accepted_values` test fails because a status, type or country code appears that is not on the list. Sometimes there is no test, and only the group "other" grows in a report.

## Check first

```sql
select status, count(*) as row_count,
       min(loaded_at) as first_seen,
       max(loaded_at) as last_seen
from raw.shipments
group by 1 order by 2 desc
```

Did an old value stop on the day the new one started? Then it may be a replacement. Is the difference only case or spaces? Then it is a spelling variant. Look at whole rows too: values in the wrong column point to a broken file.

## Likely causes

- The business added a new state.
- The sender changed the spelling, such as `Shipped` for `shipped`.
- The sender replaced words with codes.
- The columns of a file moved, so another field landed here.

## Repair

- Spelling variant: use `lower(trim(status))` in staging.
- New value with a confirmed meaning: add it to the list, and handle it in every `case` expression and filter that reads the column. Find them with `grep -rn "status" models/`.
- Meaning not known yet: keep the rows, let the test fail and report it. An `else` branch may say "unknown", but must not claim a meaning.

## Do not

- Do not add a value to the list only because it appeared in the data. That makes the test useless.
- Do not map it to the known value that looks closest.
- Do not filter the rows out. Totals would shrink without notice.

## Ask the owner when

A value is not documented. Ask what it means, whether it is a final state, whether such orders count as revenue, and whether it replaces an older value. The name alone is not proof.
