Draft, needs owner review

# Orders file came three hours late

## What was seen

Invented example. At 06:00 the orders for the previous day were missing and the freshness check failed. Customers and products were normal.

## Cause

The shop system took longer than usual to export after a big sale. The file arrived at 09:10.

## What was done

Solved by waiting. The run was repeated every hour. The fourth attempt found the complete file. No code was changed, and the report showed the previous day until then.

## What was learned

A missing file is not a reason to edit a model. The job now waits longer after sale days and calls a person after five attempts.
