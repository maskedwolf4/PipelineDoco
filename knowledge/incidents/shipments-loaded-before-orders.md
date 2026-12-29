Draft, needs owner review

# Shipments were loaded before their orders

## What was seen

Invented example. The relationship test between shipments and orders failed for 85 parcels. An hour later the same query returned none.

## Cause

The run started between two loads. New shipments were there, but the orders they belong to were still being loaded.

## What was done

Solved by waiting. A second run after both loads passed. Afterwards the schedule was changed to start when both loads report that they are complete.

## What was learned

Check the load time of both tables before searching for missing records. A gap that closes by itself is about timing.
