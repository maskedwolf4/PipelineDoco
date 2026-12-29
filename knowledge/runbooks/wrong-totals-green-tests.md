Draft, needs owner review

# Totals changed although every test passed

## Symptoms

The run is green, but revenue or the number of orders jumped or dropped, or finance reports another figure. Tests on single columns cannot see lost rows, repeated rows or a changed unit.

## Check first

Compare one day through every layer:

```sql
select 'raw' as layer, count(*) as row_count, sum(amount) as total
from raw.payments where paid_on = date '2031-03-01'
union all
select 'mart', count(*), sum(amount)
from fct_payments where paid_on = date '2031-03-01'
```

The first layer that differs contains the cause. If all layers agree, compare raw with an earlier day. A changed row count means lost or extra rows. A changed average means a unit, a currency or a definition.

## Likely causes

- An inner join or a filter drops rows.
- A join repeats rows.
- The source sends cents instead of euros, or another currency.
- Refunds changed their sign.
- A change between local time and UTC moves orders to the next day.
- A delivery was loaded only in part.
- The change is real, such as a sale.

## Repair

Correct the first layer where the total goes wrong, and rebuild what follows. Add a test that compares row counts and totals between the two layers, so that this error is caught next time. Write down which days were wrong and by how much, because someone may have used those figures.

## Do not

- Do not multiply by a factor until the total fits. A matching total is no proof of a cause.
- Do not call the change real only because the tests are green.
- Do not explain a sudden jump with "seasonal effects" without comparing earlier years.

## Ask the owner when

The raw values themselves changed level. Ask if a unit, currency or definition changed, and from which date. Ask the sales team if a campaign explains a real rise.
