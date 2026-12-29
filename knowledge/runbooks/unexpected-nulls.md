Draft, needs owner review

# Unexpected missing values: a failed not_null test

## Symptoms

A `not_null` test fails, or a report shows orders without a customer. A column can also be empty in every row while the run itself is green.

## Check first

```sql
select loaded_at::date as load_day,
       count(*) as row_count,
       count(*) - count(customer_id) as missing
from stg_orders
group by 1 order by 1 desc limit 14
```

Run the same query on the raw table. If raw has the values, our SQL loses them. All rows empty from one day on suggests a changed column. A few empty rows suggest real gaps.

## Likely causes

- A left join finds no match.
- `try_cast` turns values that it cannot read into NULL without an error.
- A field in a JSON or CSV file got a new name.
- A `case` expression has no `else`.
- The field is optional at the source, for example for guest orders.

## Repair

Repair the place where the value gets lost: the join key, the field name or the missing `case` branch. For a cast, list the values that do not convert and handle their format on purpose.

If the source confirms that the value can be absent, keep the test and limit it to the rows that need a value:

```yaml
- not_null:
    config:
      where: "order_type <> 'guest'"
```

## Do not

- Do not write `coalesce(customer_id, 0)`. It creates a customer who does not exist and still passes the test.
- Do not delete the incomplete rows. Count and show them.
- Do not remove the test because "some values are always missing".

## Ask the owner when

The values are already missing in raw. Ask if the field is optional, since when it is empty, and whether the values can be delivered again.
