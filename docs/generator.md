# The data generator

Creates the five daily source feeds, and a truth manifest for each day. **All data is synthetic.**

```
shiptrack generate --start 2026-01-01 --days 30 --profile tiny
```

Output goes to `SHIPTRACK_DATA_ROOT` (default `data/`):

```
raw/{feed}/arrival_date=YYYY-MM-DD/part-NNNNN.*      what the pipeline reads
truth/arrival_date=YYYY-MM-DD/manifest.json          true counts and outcomes
truth/arrival_date=YYYY-MM-DD/defects-NNNNN.jsonl.gz which rows are faulty, and how
```

The pipeline must never read `truth/`.

## How one day is made

1. Build the orders of that date, and of the 17 days before it, from a random stream named after the seed, date and shard.
2. Build each shipment's true journey. Whether it is late depends on service level and carrier. One stage causes the whole delay.
3. Give each event an arrival time, and add repeated and faulty rows.
4. Keep the rows that arrive on the requested date.

So a day's files depend only on seed, profile and date, not on what else was generated, or in how many processes.

## Rules worth knowing

| Rule | Reason |
|---|---|
| Dates are IST calendar days; timestamps are UTC | At 04:00 IST the UTC day is still open, so its files would be incomplete |
| No orders exist before 2026-01-01 | Otherwise early files would hold events for orders that were never delivered to the pipeline |
| Early days are smaller | Events build up over the first week as shipments overlap |
| Faulty rows are extra copies, never replacements | Rejecting them must not change the true on-time rate |
| A delivery promised on day D is final after the files of D + 3 | Events arrive at most 72 hours late |
| One order is one shipment | The source feeds don't say which lines went in which box |
| One directory holds one seed and profile | Mixing them would make the manifests wrong |
| Empty feeds still get a file | A missing file then always means a problem |

From 2026-01-16, events carry a new column, `scan_device`, to exercise schema changes.

## Where the numbers come from

Late rates by shipping mode (Same Day 45.7%, First Class 95.3%, Second Class 76.6%, Standard 38.1%) describe the DataCo Smart Supply Chain dataset by Constante, Silva and Pereira ([Mendeley Data](https://data.mendeley.com/datasets/8gx2fvg2k6/5), CC BY 4.0). They are taken from a [published analysis](https://dev.to/sugnikm/how-i-built-a-late-delivery-risk-predictor-for-apl-logistics-what-a-95-delay-rate-in-first-class-1d11), not recomputed from the file.

Everything else is an assumption: order shares, product mix, promise times, stage durations, prices and carrier differences. They are constants in [reference.py](../src/shiptrack/generator/reference.py).
