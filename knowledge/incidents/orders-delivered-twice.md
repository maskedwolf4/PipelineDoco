Draft, needs owner review

# One day of orders was delivered twice

## What was seen

Invented example. The uniqueness test on `order_id` failed for 1,912 orders, all from one day.

## Cause

The sender repeated a transfer after a network error. Both files were loaded. The rows were equal in every column except the load time.

## What was done

Repaired in code. Staging keeps the row with the latest load time for each order. The row count fell by exactly 1,912.

## What was learned

A sender may repeat a file at any time, so staging must handle it. Comparing the count before and after proved that no real order was lost.
