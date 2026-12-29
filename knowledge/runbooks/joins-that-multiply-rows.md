Draft, needs owner review

# Joins that multiply rows

## Symptoms

A mart has more rows than the table it starts from. A `unique` test fails in the mart but passes in staging. Revenue is too high, and the largest errors sit on orders with several payments or parcels.

## Check first

Count before and after the join, then find the side that repeats its key:

```sql
select
  (select count(*) from stg_orders) as orders_in,
  (select count(*) from fct_orders) as orders_out;

select order_id, count(*) as row_count
from stg_payments
group by 1 having count(*) > 1
limit 10;
```

## Likely causes

- One order has many payments, but the SQL expects one.
- Two such tables are joined in one step. Two payments and three parcels give six rows.
- The join condition is incomplete, for example without `line_number` or a validity period.
- A lookup table received a second row for the same key.

## Repair

Bring the "many" side to one row per key before the join:

```sql
with paid as (
  select order_id, sum(amount) as amount_paid
  from {{ ref('stg_payments') }}
  group by 1
)
select o.*, p.amount_paid
from {{ ref('stg_orders') }} as o
left join paid as p on p.order_id = o.order_id
```

Do this separately for each such table. Then add a `unique` test on the key of the mart and compare its totals with staging.

## Do not

- Do not use `select distinct` or `sum(distinct amount)`. Two real payments of the same amount become one.
- Do not change the left join to an inner join. That drops orders without a payment and leaves the copies.

## Ask the owner when

A lookup table that should have one row per key now has two, and nothing shows which one is valid. Ask if the key is still meant to be unique.
