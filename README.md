# ShipTrack Lakehouse

A daily batch pipeline on AWS that follows every order from purchase to delivery and answers: **which shipments were late, by how much, with which carrier, and at what cost?**

The hard part is that events arrive late, repeated and out of order, customers move, and carriers change prices. ShipTrack is designed to correct past answers without rebuilding everything.

> **Status: early development.** Generating, cleaning and loading data into silver tables works locally. AWS and dbt come next. **All data is synthetic.**

## Planned architecture

```
Generator -> S3 raw -> Glue (PySpark) -> Iceberg silver -> dbt on Athena -> Iceberg gold -> Power BI
```

Airflow runs the steps, Terraform creates the AWS resources, and GitHub Actions tests every change. The [design document](docs/ShipTrack-Documentation.md) explains the data model, the difficult cases and the build plan.

## Quick start

You need Docker. Spark tests run in a container that matches AWS Glue 5.0 (Python 3.11, Java 17, Spark 3.5.4, Iceberg 1.7.1).

```
docker compose build
docker compose run --rm app shiptrack config
docker compose run --rm app pytest
```

Create 30 small days of source files in `data/`:

```
docker compose run --rm app shiptrack generate --start 2026-01-01 --days 30
```

Load them into Iceberg tables, and compare the tables with the known truth:

```
docker compose run --rm app shiptrack load --date 2026-01-01 --days 30
docker compose run --rm app shiptrack verify
```

Read more: [how the generator works](docs/generator.md), [how files are cleaned](docs/cleaning.md), and [how tables are loaded](docs/loading.md).

To work without Docker, use Python 3.11. Spark tests are skipped here because they need Java 17:

```
python -m venv .venv
.venv\Scripts\activate          # macOS and Linux: source .venv/bin/activate
python -m pip install --upgrade pip
pip install --group dev --group spark -e .
pytest -m "not spark"
```

Checks that CI runs: `ruff check .`, `ruff format --check .`, `mypy` and `pytest`.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `SHIPTRACK_ENV` | `local` | `local` or `dev` (AWS) |
| `SHIPTRACK_DATA_ROOT` | `data` | Local directory, or an `s3://` path in `dev` |
| `SHIPTRACK_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` or `ERROR` |

Docker Compose reads these from `.env`; copy `.env.example` to start.

## Layout

| Path | Contents |
|---|---|
| `src/shiptrack/generator` | Synthetic source files |
| `src/shiptrack/transform` | Feed contracts, and rules as pure Spark functions |
| `src/shiptrack/storage` | All reads, writes and merges |
| `src/shiptrack/quality` | Row accounting and thresholds |
| `src/shiptrack/jobs` | Thin Glue entry points |
| `src/shiptrack/benchmark` | Timings and the truth check |
| `warehouse`, `dags`, `infra` | dbt, Airflow, Terraform |
| `tests/unit`, `tests/integration` | Fast tests, and Spark tests |
| `docs`, `results` | Design, and measured output |

## Credits

Late-delivery rates are based on the DataCo Smart Supply Chain dataset by Fabian Constante, Fernando Silva and António Pereira ([Mendeley Data](https://data.mendeley.com/datasets/8gx2fvg2k6/5), CC BY 4.0), as reported in a [published analysis](docs/generator.md#where-the-numbers-come-from).
