Draft, needs owner review

# Product prices arrived in cents

## What was seen

Invented example. The average product price rose from 24 to about 2,400 overnight. Every test passed, because the values were still valid numbers.

## Cause

The product system had moved to whole cents. Some products had not been converted yet.

## What was done

Handed to the source's owner, because our SQL could not tell a cheap product in euros from one in cents. They converted the rest and sent a complete new file with a unit column.

## What was learned

Never divide by 100 on suspicion. A test on the average price now warns about jumps.
