Draft, needs owner review

# Split payments doubled revenue

## What was seen

Invented example. Revenue rose by 4 percent on the day gift cards were launched. All tests passed.

## Cause

Customers could now pay one order with a gift card and a bank card. The orders mart joined payments directly, so the order total appeared once for each payment.

## What was done

Repaired in code. Payments are now summed per order before the join. A test compares the mart total with the orders table.

## What was learned

"One payment per order" was an assumption that nobody had tested. A new shop feature can break a join without any error.
