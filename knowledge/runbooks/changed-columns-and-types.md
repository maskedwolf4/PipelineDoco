Draft, needs owner review

# Changed columns and types

## Symptoms

`Binder Error: Referenced column "email" not found`, `Conversion Error: Could not convert string`, or a contract error about names or types. The quiet form: a number arrives as text, so `'10'` sorts before `'9'`.

## Check first

Compare `describe raw.customers` with the columns that staging reads. For a type problem, look at the values:

```sql
select amount, count(*) as row_count
from raw.payments
where amount is not null
  and try_cast(amount as decimal(12, 2)) is null
group by 1 limit 20
```

Before you call it a rename, compare the old and new column for the same ids. Meaning, unit and format must agree.

## Likely causes

- A column was renamed, removed or split in two.
- Text appears where numbers were: `n/a`, a currency sign, a decimal comma.
- Dates come in another format.
- The order of columns changed in a file that is read by position.

## Repair

Adapt only the staging model and keep our own column name, so that later models need no change:

```sql
select
  customer_id,
  email_address as email,
  strptime(signup_text, '%d.%m.%Y')::date as signup_date
from {{ source('shop', 'customers') }}
```

If older rows use the old format, handle both formats and check that no value is lost. If a contract is meant to change, change it in the same pull request.

## Do not

- Do not write `null as email` to satisfy a missing column.
- Do not replace `cast` with `try_cast` and ignore what turns into NULL.
- Do not pick one of two similar columns by name alone.

## Ask the owner when

A column is gone without a clear successor, two columns could replace it, or a date such as `03/04/2031` can be read in two ways. Ask for the definition and the date of the change.
