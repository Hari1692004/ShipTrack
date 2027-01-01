# Cleaning the raw files

Every raw row ends up in exactly one place: **accepted**, **duplicate** or **quarantined**.

```
shiptrack check --date 2026-01-05             validate one day; loads nothing
shiptrack score --start 2026-01-01 --days 30  compare rejected events with the truth files
```

Both print JSON, and exit with code 1 if a check fails. They need Spark, so run them in Docker.

## Steps

| Step | Code | What happens |
|---|---|---|
| Read | [storage/raw.py](../src/shiptrack/storage/raw.py) | Every value is read as text. Unreadable lines are kept, not dropped |
| Compare columns | [transform/contracts.py](../src/shiptrack/transform/contracts.py) | A new column is logged. A missing one stops the feed |
| Check rows | [transform/clean.py](../src/shiptrack/transform/clean.py) | Values are converted strictly, and each row gets a list of reasons to reject it |
| Remove copies | [transform/clean.py](../src/shiptrack/transform/clean.py) | The copy that arrived first is kept; ties are settled by row hash |
| Decide | [quality/checks.py](../src/shiptrack/quality/checks.py) | Too many bad rows, or a row unaccounted for, means the day must not be loaded |

## Rules worth knowing

| Rule | Reason |
|---|---|
| Raw rows are counted from text lines, not by the parser | A row the parser lost would otherwise go unnoticed |
| Bad rows are removed before copies are compared | A broken copy must never replace a good one |
| Events are matched on shipment, type, time and place, not `event_id` | The source can resend an event under a new ID |
| A number like 3.7 in a whole-number column is rejected | A plain Spark cast would turn it into 3 |
| Carriers are valid if they have a rate card that has already arrived | The list comes from data, not from code |
| Identical bad rows are stored once, with a count | The quarantine key is the row's hash |
| Files of one day must have the same CSV header | Otherwise values could land in the wrong column |

## What stops a day

- A feed has no files, or lacks a required column
- `raw` is not equal to `accepted + duplicates + quarantined`
- 2% or more of the rows are quarantined
- More than 1% of the rows hold a value of the wrong type

## Limits

Only copies within one day's files are removed here. A copy that arrives on a later day is caught when the day is [merged into the silver table](loading.md).
