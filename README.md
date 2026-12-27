# Jaffle Shop: from CDC events to revenue Finance can trust

A dbt project on BigQuery SQL. It keeps the current state of orders and payments, the history of customers, and daily
revenue by Finance's rules.

**Result:** 27 of Finance's 31 daily numbers match to the cent. The other four are all on 13 April and are $1,759 short,
because four hours of payment events never reached the warehouse ([details](#differences-from-finance)).

## Run it

Needs Python 3.10 and macOS or Linux. No Google account: it runs on a local BigQuery emulator.

```
make setup     # virtual environment, dbt, emulator (checksum verified)
make lint      # style of the SQL and Python, in seconds
make verify    # lint, batch 1, build, batch 2, build, compare with a full refresh; takes a few minutes
make up        # keeps a built sandbox running, to query by hand
```

`make verify` saves its output in `build_output/`:

| File | Shows |
| --- | --- |
| `1_after_batch_1.txt` | the build after batch 1 |
| `2_after_batch_2.txt` | the build after batch 2 |
| `3_unit_tests.txt` | the unit tests |
| `4_incremental_equals_full_refresh.txt` | incremental and full refresh give the same rows |

**This has only run on the emulator, not on real BigQuery.** The emulator lacks some features, so a small proxy
(`sandbox/bigquery_proxy.py`, which lists them) adapts what dbt sends. The models are standard BigQuery SQL, but
partitioning, clustering, cost and permissions are not tested.

For a real run, `profiles.yml` has a `bigquery` target. It needs:

- a project with billing on: the free BigQuery sandbox does not allow `MERGE`, and deletes partitions older than 60 days,
  which is all of this data;
- `DBT_BQ_PROJECT` and `PII_HASH_SALT` set, and the files loaded into a `raw` dataset (`load()` in `sandbox/load_raw.py`
  takes any BigQuery client);
- `dbt build --exclude-resource-type unit_test` the first time, as the unit tests read the columns of tables that must
  already exist.

## Structure

```
raw            cdc_orders, cdc_payments, customers        landed as is
 ├─ staging    stg_*                          views       rename only; customers without PII
 ├─ core       orders_current                 incremental one row per order, latest state
 │             payments_current               incremental one row per payment, latest state
 │             customers_history              table       every version of a customer, PII hashed
 ├─ restricted customers_snapshot             snapshot    where history is recorded (SCD2)
 │             customers_history_pii          view        the same history with readable PII
 └─ marts      revenue_payments               table       each payment, and why it does or does not count
               daily_revenue                  table       what Finance reads
```

- **CDC logic and business rules are apart.** Core answers "what does the app database say now?" and marts answers
  "what counts as revenue?". Either can change without the other.
- **`revenue_payments` explains every number.** Each payment has an `exclusion_reason`, so "why is this day lower?" is one
  query.
- **`daily_revenue` is rebuilt in full.** Orders are returned up to a week after they are created, which changes past
  days. The table is small, so rebuilding is simpler and safer than working out which days changed.

## Incremental approach

Each run of `orders_current` and `payments_current`:

1. reads the events that **arrived** (`ingested_at`) since the last run, plus a 3-hour overlap;
2. drops any event whose `lsn` is not higher than the stored row's;
3. keeps the highest `lsn` per id, and merges it on the id.

| Problem in the data | How it is handled |
| --- | --- |
| Events land up to 59 hours late | Read by arrival time, not by when the change happened |
| Late events are older than what is stored (15 orders, 5 payments in batch 2) | Step 2 ignores them |
| Repeated events (242 for orders, 123 for payments) | The same `lsn` is never applied twice |
| `source_ts` is wrong for ordering: on all 13 deleted orders another event has a later one | Only `lsn` decides order |
| Deleted orders could come back with a late update | The row stays, with `is_deleted = true` and its `lsn` |
| `payments.gateway` appears in batch 2 | Staging returns null until the column exists |

**Proof:** `make verify` builds batch 1 then batch 2 in one warehouse, and everything at once in a second one, then compares
every row and column of `orders_current`, `payments_current` and `daily_revenue`. It also builds again with no new data and
checks that nothing changes.

**What could break it**

- An event that becomes visible more than 3 hours after its own `ingested_at` is skipped. Raise
  `incremental_lookback_hours`, or run a full refresh.
- `lsn` starting again from a lower value, for example after the database is restored elsewhere. New events would look
  old and be ignored. It needs a new snapshot and a full refresh.
- Raw events being deleted: a full refresh could then no longer rebuild the tables.
- A new column added to a model is filled only for rows that change afterwards, until a full refresh. The same goes for
  `gateway` if a current-state model runs without its staging view being rebuilt first.
- Events lost before the warehouse. No SQL can recover them, as 13 April shows.
- The customer snapshot sees only what is in each export. Two changes between exports show as one, and a missed export
  is lost. An incomplete export would close the customers it leaves out.

## Differences from Finance

Ours minus Finance's, for orders created 10 to 16 April. All other days and methods match exactly.

| Order date | Method | Orders | Amount |
| --- | --- | --- | --- |
| 13 Apr | bank_transfer | -10 | -$131 |
| 13 Apr | coupon | -9 | -$139 |
| 13 Apr | credit_card | -39 | -$1,224 |
| 13 Apr | gift_card | -10 | -$265 |
| | | | **-$1,759** |

**Most likely cause: payment events from 10:00 to 14:00 UTC on 13 April were lost before Kafka.**

- There is no payment event between 09:59:15 and 14:00:15, while orders kept arriving at the normal rate.
- 83 payment ids are missing from the sequence, and 66 live orders have no payment. All 66 were created between 10:06
  and 13:52 that day.
- Kafka offsets have no gap, so the events were never written to Kafka. That points to the Debezium connector or its
  replication slot, not to the warehouse load.

**The fix** is upstream: take a new snapshot of `payments` for that period and append it. The models will pick it up with
no change. I did not adjust the numbers.

The four differences are listed in `seeds/known_revenue_differences.csv`. The reconciliation test fails on any other
difference, and also when one of these goes away, so the list cannot go stale.

**These match Finance, but are worth a question**

- Payment 2186 is a successful payment of **-$39**. Finance counts it, so we do too. Is it a refund?
- Orders 400, 1300 and 2200 belong to customers (900, 901, 902) who are not in the export. Finance counts them, so the
  join must not drop them.

## Tests

- **Fail the build:** unique and non-null keys, accepted statuses, overlapping customer versions, readable PII outside
  `restricted`, any unexplained difference from Finance.
- **Warn:** orders without a payment, unknown customers or orders, unknown payment methods, negative amounts, Finance's
  file not loaded. These need a person to look, but should not stop the other numbers.
- **Contract:** the build fails if `daily_revenue` no longer has the column names and types Finance relies on.
- **Lint:** SQLFluff for the SQL, Ruff for the Python. The files SQLFluff cannot read are listed in `.sqlfluffignore`.
- **Unit tests:** late, repeated and out-of-order events; the first events after an empty build; each of Finance's
  exclusion rules.

After batch 1, the Finance comparison has nothing to compare: the file runs to 16 April, so it is loaded with batch 2. A
warning says so, instead of letting the test pass silently.

## PII

- Readable names, emails and phones exist only in `raw` and `restricted`. In BigQuery, access is granted per dataset, so
  analysts get `core` and `marts` only. Everything there is a table, because reading a view also needs access to the
  tables behind it.
- `customers_history` has salted hashes of email and phone. They show that a value changed and can be joined on, but
  not what it is. Names are left out.
- The salt comes from `PII_HASH_SALT`. Only the sandbox has a default: any other target fails without it. dbt writes the
  salt into the SQL it runs, so anyone who can read the project's query history can see it. In production I would use
  BigQuery policy tags on the PII columns, and keys held in Cloud KMS.
- A test fails if a PII column name appears outside `restricted`.

## Assumptions

- `lsn` always increases within a table, as the brief says.
- A customer is a test customer if the latest export says so.
- `gateway` is unknown (null) for payments made before the column existed.
- Finance's file is final for 10 to 16 April.

## With more time

1. Run it on a real BigQuery project, and check partition pruning and cost.
2. Alert on gaps in the event stream itself, such as an hour with orders but no payments, so a loss is noticed the same
   day.
3. Add source freshness checks, a schedule, and CI that runs `make verify` on each pull request.
4. Policy tags, KMS and a process to erase a customer, including from raw and the snapshot.
5. Make `daily_revenue` incremental by order date, once a full rebuild costs too much.

## How it was built

With the help of an AI coding agent, including a separate agent for review.
`NOTICE.md` says where the data comes from.
