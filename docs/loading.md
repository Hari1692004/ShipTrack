# Loading the silver tables

Each arrival date is cleaned, then merged into Iceberg tables. Loading a day again, or loading days in another order, gives the same tables.

```
shiptrack load --date 2026-01-01 --days 30   load days in date order; stops at the first failure
shiptrack verify                             compare the tables with the truth files
```

Both print JSON, and exit with code 1 if something is wrong. They need Spark, so run them in Docker.

## Steps for one day

1. Clean all five feeds ([how](cleaning.md)). If any feed fails its checks, load none of them.
2. Replace that day's rows in `quarantine`. This happens even for a failed day, so the bad rows can be inspected.
3. For each feed, compare the accepted rows with the table, then merge only what would change it.
4. Check that `raw = inserted + already loaded + duplicates + quarantined`.
5. Save one row per feed in `pipeline_runs`.

The code is in [jobs/load.py](../src/shiptrack/jobs/load.py) and [storage/tables.py](../src/shiptrack/storage/tables.py).

## Which copy is kept

When a key is already in the table, the copy with the earliest arrival date, then arrival time, then row hash is kept.

| Loaded first | Loaded second | Result |
|---|---|---|
| Original (Monday) | Resend (Thursday) | The original stays |
| Resend (Thursday) | Original (Monday) | The original replaces the resend |

Any two copies can be ranked this way, so the winner never depends on loading order.

## Rules worth knowing

| Rule | Reason |
|---|---|
| If nothing would change, nothing is written | A repeated load creates no new Iceberg snapshot |
| "Inserted" is how much the table grew; "already loaded" comes from a join | They are measured separately, so a faulty merge breaks the accounting |
| Only partitions within the incoming dates are read | Event time is part of the key, so other partitions can't match |
| `order_lines` is partitioned by month of arrival | Lines carry no order date |
| A retry with the same run ID replaces its record | One run never counts twice in `pipeline_runs` |

## The fast Parquet reader is switched off

Iceberg 1.7.1 has a [known bug](https://github.com/apache/iceberg/issues/12178) in its vectorized reader. In files with more than 5,000 rows, reading a dictionary-encoded integer or date column writes outside its memory. This can crash Java or return wrong values.

Version 1.8.0 fixes it, but AWS Glue 5.0 comes with 1.7.1, and local runs should match Glue. So every table sets `read.parquet.vectorization.enabled = false`. Reads are slower, but correct. Small test data never showed the problem; the first full-size load did. A test now covers it.

## Limits

- **One writer at a time.** Nothing prevents two loads from running together.
- **The five tables commit separately.** After a crash, some may be loaded and others not. Running the day again fixes this, and gold should be built only after a successful load.
- **A day's files must not change after a successful load.** Rows already loaded stay, even if they disappear from a corrected file.
- **Small days take about as long as medium ones.** Most of the time for a small day is Spark planning its queries.
