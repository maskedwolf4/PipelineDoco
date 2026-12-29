Draft, needs owner review

# Duplicate keys and safe deduplication

## Symptoms

A `unique` test on a key fails, for example on `order_id`. Order counts and revenue may be slightly too high. The `unique` test ignores NULL keys, so test `not_null` as well.

## Check first

Are the extra rows exact copies, or do they differ?

```sql
select order_id, count(*) as copies,
       count(distinct (customer_id, status, amount)) as versions
from raw.orders
group by 1 having count(*) > 1
```

Compare the business columns and leave out load times. One version means plain copies. More versions mean updates, or different orders that share an id. If raw has no duplicates, a join in our own SQL creates them.

## Likely causes

- The same file was loaded twice, or the sender repeated a delivery.
- The source sends a new row each time an order changes.
- The key is wrong: one row is an order line, so the key is `order_id` plus `line_number`.
- A join in our code repeats rows.

## Repair

Deduplicate once, in staging, and keep the newest row by a rule you can explain:

```sql
select * from {{ source('shop', 'orders') }}
qualify row_number() over (
  partition by order_id
  order by updated_at desc, loaded_at desc
) = 1
```

Count rows before and after. The difference must equal the number of extra copies you found. If the key was wrong, correct the key and its test instead.

## Do not

- Do not use `row_number()` without an order that means something. It keeps a random row, and the next run may keep another.
- Do not put `distinct` on a mart to hide a join that repeats rows.
- Do not drop rows with different amounts before you know which amount is right.

## Ask the owner when

Rows with the same key disagree and no column shows which one is newer, or one id is used for two different orders. Ask which row is valid and whether an id can be reused.
