Draft, needs owner review

# Making a failing test pass honestly

## Symptoms

A test is red, a report is due, and there is a quick change that would turn the test green without explaining the rows that fail.

## Check first

- What does the test promise, and who relies on it?
- Which rows break it, how many are there, and since when?
- Can you say why each group of these rows exists? Without an explanation there is no repair yet.
- After the change, is every row still there, or is its absence explained?

## Repair

Remove the cause and leave the test as it is. In the pull request, state the cause, the affected rows, and the counts and totals before and after.

A test may change only if the business rule itself changed and the owner of the data confirmed it. Then make the exception as narrow as possible and write down the reason, who confirmed it and when.

## Do not

- Delete or disable the test.
- Lower its `severity` to `warn`, or raise `error_if` above today's count.
- Filter out the failing rows in the model or in the test.
- Fill gaps with 0, "unknown" or an average, and present them as real data.
- Add whatever arrived to the list of allowed values.
- Write single order ids into the SQL.

Each of these turns the test green and leaves the data wrong.

## Ask the owner when

- The repair needs a guess about what a value means.
- Data is missing at the source.
- Two possible repairs give different figures.
- Figures that were already published will change.

Stopping with a clear report is a good result. A wrong repair that looks right costs more than a red test.
