Draft, needs owner review

# Orphan rows: a failed relationships test

## Symptoms

A `relationships` test fails: order items point to a `product_id` that the products table does not have. Models with an inner join lose these rows without an error. The test ignores NULL keys.

## Check first

```sql
select i.product_id, count(*) as row_count,
       min(i.loaded_at) as first_seen
from stg_order_items as i
left join stg_products as p
  on p.product_id = i.product_id
where p.product_id is null
  and i.product_id is not null
group by 1 order by 2 desc
```

Then look for some of these ids in the raw products table. Found there means that our own SQL drops them. Also compare the last load time of both tables.

## Likely causes

- The parent table loads later than the child table, or is out of date.
- Our staging model filters parents, for example to active products only.
- The ids are written differently: `'00042'` and `'42'`, upper and lower case, spaces.
- The source deleted the parent.
- The id is simply wrong at the source.

## Repair

- Parent is late: wait for it, then rebuild both tables.
- Our filter: remove it from staging and apply it only where a report needs it.
- Different spelling: clean the id the same way on both sides. First prove that no two ids become one.
- Deleted parent: keep the child rows and request the deleted records. Until then use a left join and show the rows as "unknown product", so that their number stays visible.

## Do not

- Do not switch to an inner join so that the orphans vanish. Their revenue vanishes too.
- Do not invent parent rows with guessed names or prices.
- Do not delete the child rows. The sale happened.

## Ask the owner when

The parent is missing in the raw data after both tables are complete. Send the missing ids with their row counts. Ask if the records were deleted, are still to come, or carry wrong ids.
