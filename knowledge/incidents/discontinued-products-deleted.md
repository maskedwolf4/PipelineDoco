Draft, needs owner review

# Discontinued products were deleted at the source

## What was seen

Invented example. 260 order items pointed to products that no longer existed. Revenue per category was too low, while total revenue was right.

## Cause

A clean-up in the product system had erased discontinued products instead of marking them inactive.

## What was done

Handed to the source's owner, who restored the records with an `is_active` flag. Meanwhile the report showed these sales as "unknown product".

## What was learned

Old sales need old products. We did not rebuild names from memory. The owner now marks products and never erases them.
