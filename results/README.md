# results

Raw benchmark and truth-check output, including slow and failed runs.

Every number here comes from **synthetic data**.

| File | What it shows | Made with |
|---|---|---|
| `defects-tiny-30-days.json` | Planted bad events caught, and good events rejected | `shiptrack generate --start 2026-01-01 --days 30`, then `shiptrack score --start 2026-01-01 --days 30` |
| `silver-tiny-30-days.json` | Rows in the silver tables against the truth | `shiptrack load --date 2026-01-01 --days 30`, then `shiptrack verify` |
| `silver-normal-7-days.json` | The same at full size | As above, with `--days 7`, on `--profile normal` data |
| `defects-normal-7-days.json` | The same at full size | As above, with `--days 7`, and `--profile normal` for `generate` |
