Draft, needs owner review

# Customer email column was renamed

## What was seen

Invented example. The customers staging model stopped with a Binder Error: column `email` not found. Eleven later models were skipped.

## Cause

A new version of the customer export called the column `contact_email`. For 500 customers, the values were the same as in the last delivery.

## What was done

Repaired in code. Staging reads `contact_email` and still calls it `email`. No later model changed.

## What was learned

Compare values before trusting a similar name: the export also had a `billing_email`, which differed for many customers.
