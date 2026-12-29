Draft, needs owner review

# Weekend orders were skipped for weeks

## What was seen

Invented example. The incremental orders table had about 2 percent fewer rows than raw. All missing orders came from the shop's offline tills.

## Cause

The tills send weekend orders on Monday. The model took only orders with an order date later than its newest one, so these were never picked up.

## What was done

Repaired in code. The model now filters by load time and looks back seven days. One backfill, tested on a copy, added 3,480 orders.

## What was learned

The date of an order and the date of its arrival are different things. A weekly count against raw would have shown this early.
