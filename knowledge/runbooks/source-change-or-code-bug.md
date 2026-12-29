Draft, needs owner review

# Source change or code bug?

## Symptoms

A model or test that passed yesterday fails today, or a number moved. Nobody knows yet whether the input or our SQL is responsible.

## Check first

1. Did our code change since the last good run? Look at the failing model and all its parents.
2. Did the input change? Compare columns, types, row count and latest load time with the last good day.
3. List the parents with `dbt ls --select "+fct_orders"`. Walk upstream to the first table that looks wrong.
4. Query the raw table itself. Wrong in raw means the source. Right in raw but wrong later means our code.

## Likely causes

- Only the code changed: a bug in that change.
- Only the input changed: the source has a new shape, meaning or timing.
- Both changed: run the old code on today's data, so that only one thing differs.
- Neither changed: SQL that depends on the clock (`current_date`), a number that outgrew its type, or an ordering with ties that picks another row each run.

## Repair

Repair the first wrong place, not the place where the test fired. A renamed column belongs in the staging model. A logic error belongs in the model that introduced it. Missing or damaged raw data needs a new delivery, because SQL cannot recreate it.

Then rebuild that model and everything after it:

```
dbt build --select "stg_orders+"
```

## Do not

- Do not correct a mart to make up for a mistake in staging. Other models still read the wrong data.
- Do not blame the last merged change without proof. Show that the old code gives the right result on the same data.

## Ask the owner when

The raw data itself is wrong, or its meaning is unclear. Send the table name, the first bad load time, the number of affected rows, three example keys and one precise question.
