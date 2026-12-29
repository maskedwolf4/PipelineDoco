Draft, needs owner review

# Unknown shipment status "held"

## What was seen

Invented example. The list test on shipment status failed: 37 parcels had the value `held`.

## Cause

The carrier had introduced a new state. The name could mean a customs check, a payment problem or a parcel waiting in a shop.

## What was done

Handed to the source's owner. They answered after a day: the parcel waits for customs papers and is not delivered. Only then was the value added to the list and counted as "in transit".

## What was learned

Our first guess was the parcel in the shop, which would have counted as delivered. One day with a red test was better.
