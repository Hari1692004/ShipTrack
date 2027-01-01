# ShipTrack Lakehouse: project documentation

**Status: design.** Nothing here is a measured result. Items marked **[confirm]** are assumptions to check in the PR that uses them.

## 1. Summary

ShipTrack is a daily batch pipeline on AWS that follows every order from purchase to delivery. By 06:00 IST each day it answers: **which shipments were late, by how much, with which carrier, and at what cost?**

The difficult part is that shipment data arrives late, repeated and out of order, while customers move and carriers change their prices. ShipTrack corrects yesterday's answers when that happens, without rebuilding everything.

### Questions it answers
- What share of shipments arrive by the promised time, by carrier, route and service level?
- Which stage causes the delay: pickup, line haul or last mile?
- Which open shipments have already missed their promise?
- What does each shipment cost at the rate in force when it shipped?

### Goals
1. Turn messy daily files into tables that analysts can trust.
2. Handle events up to 72 hours late without a full rebuild.
3. Keep correct history of customers and carrier rates.
4. Make every run safe to repeat.
5. Create all cloud resources from code, and remove them with one command.
6. Measure speed, cost and data quality honestly.

### Not goals
- Real-time tracking
- Delay prediction
- Production uptime: Airflow runs on a personal computer

### How it differs from FlightOps
| | FlightOps | ShipTrack |
|---|---|---|
| Runs on | One PC | AWS |
| Data | Complete monthly files | Daily files with late and repeated events |
| Incremental unit | Whole month | Only the shipments that changed |
| Main fact | One fixed row per flight | A row updated as the shipment moves |
| History | Airport versions given by the source | Built from a change feed, including backdated changes |
| Scheduling | Run by hand | Airflow with retries and backfill |

## 2. Main ideas to understand first

| Idea | In plain words |
|---|---|
| **Lakehouse** | Files in cheap storage (S3) that behave like database tables |
| **Bronze, silver, gold** | Raw copy, cleaned data, business-ready tables |
| **Iceberg** | The table format that adds safe updates, history and row-level merges to files on S3 |
| **Grain** | What exactly one row means. Decide it before anything else |
| **Star schema** | Facts (events and amounts) surrounded by dimensions (who, where, when) |
| **Accumulating snapshot** | One row per shipment, filled in as it reaches each stage |
| **SCD type 2** | Keep a new row for each version of a customer, with start and end dates |
| **Event time and arrival time** | When it happened, and when we received it. Late data means they differ |
| **Idempotent** | Running it again gives the same result |
| **Backfill** | Processing past days |
| **Partition pruning** | Reading only the files a query needs. Athena charges by data read |

## 3. Data

### Why generated data
No public source offers daily shipment events with carriers, late arrivals and changing customers. A generator also gives known defects, so detection can be measured. The README must say plainly that the data is synthetic.

To keep it realistic, take delay rates by shipping mode and product mix from the public **DataCo Smart Supply Chain** dataset (Constante, Silva and Pereira, Mendeley Data, CC BY 4.0). Credit it in the README.

### Generator design
The generator is a pure function of `seed` and `date`. The same inputs always create identical files.

1. For each order date, create orders, lines and each shipment's full journey.
2. Give every event an `event_time` and a later `arrival_time`.
3. Write the file for day D using all events that **arrive** on D, including those from earlier orders.
4. Write a **truth manifest** for D: true counts, true on-time rate, and every defect added.

The pipeline must never read the manifest. Only the tests and the results report may.

### Files per day
| File | Format | Contents |
|---|---|---|
| orders | CSV, gzip | Order, customer, service level, promised time |
| order_lines | CSV, gzip | Product, quantity, price |
| shipment_events | JSON lines, gzip | One row per tracking event |
| customer_changes | JSON lines | New address or segment, with `effective_at` |
| carrier_rates | CSV | New rate cards, with `effective_from` |

Path: `s3://{bucket}/raw/{feed}/arrival_date=YYYY-MM-DD/`

### Shipment journey
`BOOKED -> PICKED_UP -> DEPARTED_ORIGIN -> ARRIVED_HUB -> OUT_FOR_DELIVERY -> DELIVERED`

Side paths: `EXCEPTION` (may recover), `CANCELLED`, `RETURNED`.

### Defects to add
| Defect | Suggested rate | Expected handling |
|---|---|---|
| Exact repeated event | 1% | Keep one |
| Same event with a new event ID | 0.3% | Keep one |
| Late by 1 to 72 hours | 3% | Accept and update the shipment |
| Out of order | 2% | Use event time, not arrival order |
| Missing shipment ID | 0.1% | Quarantine |
| Unknown carrier | 0.1% | Quarantine |
| Negative weight | 0.1% | Quarantine |
| Time in the future | 0.05% | Quarantine |
| New column added mid-month | once | Accept, record the change |
| Required column removed | test only | Stop the run |

### Size
| Profile | Events a day | Use |
|---|---|---|
| tiny | 2,000 | Tests and CI |
| normal | 1 million, about 140,000 shipments | 30-day dataset |
| large | 10 million | One stress day |

## 4. Architecture

```
 Generator ---> S3 raw ---> Glue job (PySpark) ---> Iceberg silver ---> dbt on Athena ---> Iceberg gold
                                  |                                          |                  |
                                  v                                          v                  v
                             quarantine                                  data tests       Power BI dashboard

 Airflow (Docker, on the PC) starts and checks every step
 Terraform creates S3, Glue, Athena, IAM and budget alerts
 GitHub Actions tests every change
```

| Layer | Tool | Why |
|---|---|---|
| Storage | S3 | Cheap, standard data lake |
| Catalog | Glue Data Catalog | Shared by Spark and Athena |
| Processing | PySpark on Glue 5.0 | No cluster to manage. Includes Iceberg 1.7.1 |
| Tables | Apache Iceberg | Merges, atomic commits, schema changes |
| Modeling | dbt with the Athena adapter | Tested, documented SQL |
| Queries | Athena | Pay per query, nothing left running |
| Orchestration | Airflow in Docker | Free, and widely requested |
| Infrastructure | Terraform | Repeatable, and easy to remove |
| Dashboard | Power BI Desktop | Free |

### Athena or Redshift?
Use **Athena**. AWS's service list puts Glue, Athena and S3 in the Free plan, while Redshift and EMR need the Paid plan. Athena also has no idle cost.

Redshift is an optional extension (section 14). **Don't list it as used unless you run it.**

## 5. Data model

### Silver tables (Iceberg, database `shiptrack_silver`)
| Table | One row is | Unique key | Partition |
|---|---|---|---|
| orders | an order | order_id | month of order date |
| order_lines | a product on an order | order_id, line_no | month of arrival date |
| shipment_events | a real tracking event | event_key | day of event time |
| customer_changes | a customer change | customer_id, effective_at | none |
| carrier_rates | a rate card version | carrier_id, service_level, effective_from | none |
| quarantine | a rejected row | feed, arrival_date, row_hash | arrival date |
| pipeline_runs | a feed processed in a run | run_id, feed | none |

`event_key` is a hash of `shipment_id`, `event_type`, `event_time` and `location_id`. It catches the same event sent under a new ID, which `event_id` alone would miss.

Every row keeps `arrival_date` and `loaded_at`.

### Gold tables (Iceberg, database `shiptrack_gold`)
| Table | Type | One row is |
|---|---|---|
| fct_shipment | Accumulating snapshot | a shipment, updated as it moves |
| fct_shipment_event | Transaction fact | a tracking event |
| fct_order_line | Transaction fact | a product on an order |
| dim_customer | SCD type 2 | a version of a customer |
| dim_carrier_rate | SCD type 2 | a version of a carrier's rate |
| dim_location, dim_date | Fixed | a place, a day |
| mart_delivery_daily | Summary | promised date, carrier, service level, route |
| mart_open_breaches | Summary | an undelivered shipment past its promise |

### fct_shipment columns
| Group | Columns |
|---|---|
| Keys | shipment_id, order_id, customer_key, carrier_rate_key, origin_id, destination_id |
| Milestones | booked_at, picked_up_at, departed_at, arrived_hub_at, out_for_delivery_at, delivered_at |
| Promise | promised_at, status, is_late, minutes_late |
| Stage times | pickup_minutes, line_haul_minutes, last_mile_minutes |
| Cost | weight_kg, shipping_cost |
| Audit | last_event_arrival, updated_at |

### Business rules
| Rule | Definition |
|---|---|
| On time | `delivered_at <= promised_at` |
| Late | Delivered after the promise, or still open past it |
| Not counted | Cancelled before pickup, and open shipments not yet due |
| On-time % | On time / (on time + late) |
| Milestone time | Earliest valid event of that type |
| Shipping cost | Weight x the rate in force at pickup |

Write these once in dbt and reuse them everywhere.

## 6. The difficult parts

### 6.1 Late events
**Problem:** a pickup event for Monday arrives on Thursday. Processing only Thursday's events leaves Monday's shipment wrong. Rebuilding every day is slow and costly.

**Solution:** load by **arrival** date, then update only the shipments that received something new.

```sql
with changed as (
    select distinct shipment_id
    from {{ ref('stg_shipment_events') }}
    {% if is_incremental() %}
    where arrival_date >= date '{{ var("run_date") }}'
    {% endif %}
)
select e.shipment_id,
       min(case when e.event_type = 'PICKED_UP' then e.event_time end) as picked_up_at,
       min(case when e.event_type = 'DELIVERED' then e.event_time end) as delivered_at
from {{ ref('stg_shipment_events') }} e
join changed c on c.shipment_id = e.shipment_id
group by e.shipment_id
```

The result is merged on `shipment_id`. Each changed shipment is rebuilt from **all** its events, so arrival order doesn't matter. Add an `event_time` lower bound to limit how much history Athena reads. Set it longer than the longest shipment plus 72 hours, and test it.

An open shipment can become late without any new event. Calculate that in `mart_open_breaches` and the daily mart each day, not only when events arrive.

### 6.2 Customer history with backdated changes
**Problem:** on 10 March we learn that a customer moved on 1 March. Orders from 1 to 10 March now point to the wrong address.

**Solution:** build versions from the change feed instead of from the day we noticed.

```sql
select to_hex(md5(to_utf8(customer_id || '|' || cast(effective_at as varchar)))) as customer_key,
       customer_id, city, state, segment,
       effective_at as valid_from,
       lead(effective_at) over (partition by customer_id order by effective_at) as valid_to
from {{ ref('stg_customer_changes') }}
```

Facts join to the version in force when the order was placed:

```sql
on  o.customer_id = d.customer_id
and o.ordered_at >= d.valid_from
and (o.ordered_at < d.valid_to or d.valid_to is null)
```

When a backdated change arrives, facts for **those customers** must get their key again. Add them to the `changed` list.

**Why not dbt snapshots?** They record when dbt saw a change. Here the source says when it took effect, which is what the business needs.

### 6.3 Safe reruns
| Step | How it stays safe |
|---|---|
| Raw | Same path and same content for a date |
| Silver | MERGE on the unique key |
| Quarantine | Replace that arrival date |
| Gold | MERGE on the unique key, with a fixed `run_date` |
| Airflow | Uses the scheduled date, never "today" |

If the same event arrives twice, keep the copy that arrived first. If two copies arrive together, choose by row hash. The result never depends on processing order.

### 6.4 Nothing lost quietly
For each feed and run: `raw = inserted + already loaded + duplicate in file + quarantined`. If this doesn't hold, the run stops before gold is built.

### 6.5 Schema changes
| Change | Response |
|---|---|
| New optional column | Accept and log it. Add it to silver through a reviewed change |
| Required column missing or renamed | Stop, and alert |
| Type changed | Bad values are quarantined. Stop if more than 1% fail |

## 7. Pipeline steps

Airflow DAG `shiptrack_daily`, scheduled in the `Asia/Kolkata` time zone at 04:00. Target: finished by 06:00 IST.

| # | Task | Does | On failure |
|---|---|---|---|
| 1 | wait_for_files | Check that all five feeds have arrived | Retry until 05:00, then alert |
| 2 | load_silver | Run the Glue job for one arrival date | Retry twice |
| 3 | check_silver | Row accounting and quarantine rate | Stop |
| 4 | dbt_build | Build and test gold | Retry once |
| 5 | publish_metrics | Save run time, rows, data read, cost | Warn |
| 6 | notify | Report success or failure | |

Weekly DAG `shiptrack_maintenance`: compact files with `OPTIMIZE`, then clean old snapshots with `VACUUM`. It never overlaps the daily run.

**Backfills:** run one arrival date at a time for silver and gold, in date order. Glue jobs for different dates may run in parallel only after testing for Iceberg commit conflicts.

Airflow runs only while the PC is on. State this when reporting the 06:00 target.

## 8. Data quality

| Check | Where | If it fails |
|---|---|---|
| All feeds present | Airflow | Stop |
| Required columns | Glue | Stop |
| Row accounting | Glue | Stop |
| Quarantine below 2% | Glue | Stop |
| Unique and not-null keys | dbt | Stop |
| Every fact matches its dimensions | dbt | Stop |
| Milestones in a sensible order | dbt | Warn |
| Versions of a customer never overlap | dbt | Stop |
| Mart totals equal fact totals | dbt | Stop |
| Daily volume within 50% of the 7-day average | dbt | Warn |

**Truth check, outside the pipeline:** compare the gold on-time rate and the defects found with the generator's manifest.

## 9. AWS setup

### Resources, all created by Terraform
- One S3 bucket with `raw/`, `silver/`, `gold/`, `athena-results/` and `code/`
- Two Glue databases and one Glue job
- One Athena workgroup with a data limit per query
- IAM roles for Glue, local use and GitHub Actions
- Budget alerts, created **first**

### Glue job settings
| Setting | Value |
|---|---|
| Version | 5.0 |
| Workers | 2 x G.1X |
| `--datalake-formats` | iceberg |
| Timeout | 20 minutes |
| Max concurrent runs | 1 |

Spark also needs the Iceberg extension and a catalog named `glue_catalog` that uses `GlueCatalog` and `S3FileIO`, as shown in AWS's Iceberg guide.

### Security
- Turn on MFA for the root user, and don't use root for daily work.
- AWS lists IAM Identity Center as unsupported on the Free plan. Use one IAM user with MFA whose only permission is to assume the project role.
- GitHub Actions signs in with OIDC, so no AWS keys are stored there.
- Block public access on the bucket. Use encryption.
- Give the Glue role access only to this bucket and these databases.
- Never commit `.env`, Terraform state or keys.

### Cost
List prices, which vary by region **[confirm for ap-south-1]**: Glue $0.44 per DPU-hour with a 1-minute minimum. Athena $5 per TB read, with a 10 MB minimum per query.

| Item | Calculation | Estimate |
|---|---|---|
| One Glue run, 10 minutes | 2 DPU x 1/6 hour x $0.44 | $0.15 |
| 100 Glue runs | | $15 |
| Athena, 200 GB in total | 0.2 TB x $5 | $1 |
| S3, 10 GB | | under $1 a month |

New AWS customers get $100 in credits and can earn up to $100 more, for up to 6 months or until the credits run out. The project should fit well inside that.

**Cost rules**
1. Set budget alerts at $5, $20 and $50 before creating anything else.
2. Build and test on the PC first. Open the AWS account at PR 5, so its 6 months aren't spent on local work.
3. Use the tiny profile until a job works.
4. Limit data read per Athena query.
5. Run `terraform destroy` when finished, then check the billing page the next day.

## 10. Development and testing

| Where | What runs |
|---|---|
| PC, in Docker | Generator, Spark jobs with local Iceberg, Airflow |
| GitHub Actions | Lint, unit and Spark tests, `terraform validate`, `dbt parse` |
| AWS dev databases | Glue job, dbt models and tests |

dbt runs only on Athena, so there is one SQL dialect to maintain. The cost is that model tests need AWS.

**Tests that matter most**
- Loading a day twice changes nothing.
- Loading days in a different order gives the same gold result.
- A late event corrects its shipment and no other.
- A backdated address change moves the right orders to the new version.
- An incremental build equals a full rebuild.
- Every added defect is found, with no good rows rejected.

## 11. Measurement plan

### Rules
- Change one thing at a time. Run each test 5 times and report the median.
- Record worker type, worker count, rows and dates.
- Save raw outputs in `results/`, including slow and failed runs.
- Say "synthetic data" beside every number.

| Result | How to measure | Compare |
|---|---|---|
| Daily run time | Airflow and Glue run times | Full rebuild against incremental |
| Data read by Athena | `DataScannedInBytes` for 5 fixed queries | Unpartitioned against partitioned |
| Small files | File count and average size, from Iceberg's `files` table | Before and after `OPTIMIZE` |
| Cost per run | DPU-hours x rate + bytes read x rate | Before and after |
| Defects found | Found / added, by type | Against the manifest |
| False rejections | Good rows quarantined / good rows | Target 0 |
| Correctness | Gold on-time % minus true on-time % | Target 0.00 |
| 06:00 target | Runs finished in time / scheduled runs | 30 days |
| Recovery | Time from failure to a good rerun | 3 staged failures |

**Traps**
- Athena can reuse earlier results. Turn that off for tests.
- Tables under 10 MB hide improvements because of Athena's minimum charge.
- For small-file tests, don't create an artificially bad "before". Use the files the daily loads naturally leave.
- 30 simulated days run in an hour aren't 30 days of meeting a 06:00 target. Report them as a backfill.

### Failure drills
1. A corrupt file arrives.
2. The Glue job is stopped midway.
3. One feed arrives after the deadline.

## 12. Project structure

```
shiptrack-lakehouse/
  src/shiptrack/
    config.py, cli.py
    generator/        orders, journeys, defects, manifest
    jobs/             Glue entry points
    transform/        pure Spark rules
    storage/          Iceberg reads, merges
    quality/          row accounting, thresholds
    benchmark/        timings, Athena data read, truth check
  warehouse/          dbt: staging, dimensions, facts, marts, tests
  dags/               shiptrack_daily.py, shiptrack_maintenance.py
  infra/              Terraform: storage, glue, athena, iam, budget
  tests/              unit, integration, fixtures
  docs/               this document, data dictionary, decisions, runbook
  results/            measured outputs
  .github/workflows/
```

Keep Glue entry points thin. All logic goes in `transform/`, so it can be tested without AWS.

### Commands
| Command | Does |
|---|---|
| `shiptrack generate --start 2026-01-01 --days 30 --profile tiny` | Create raw files and manifests |
| `shiptrack load --date 2026-01-05` | Load one arrival date to silver |
| `dbt build --vars '{run_date: 2026-01-05}'` | Build and test gold |
| `shiptrack verify` | Compare gold with the manifest |
| `shiptrack benchmark` | Run timings and save results |

## 13. Build plan

| PR | Adds | Done when |
|---|---|---|
| 1 | Skeleton, settings, CI, Docker | CI passes |
| 2 | Generator and truth manifest | Same seed gives identical files |
| 3 | Silver: validation, dedupe, quarantine | Row accounting holds, and all defects are found |
| 4 | Silver: Iceberg merges, late and repeated data | Loading a day twice changes nothing |
| 5 | Terraform, budget alerts, Glue job | One day loads on AWS |
| 6 | dbt: dimensions with history | Backdated changes are handled |
| 7 | dbt: facts and marts | Late events correct their shipments |
| 8 | Airflow DAGs and alerts | A 7-day backfill runs without help |
| 9 | Benchmarks, compaction, truth check | Every result is saved |
| 10 | Dashboard, failure drills, README | Someone else can follow the README |

PRs 1 to 4 need no AWS account. Keep each PR small, with passing CI.

**Smallest useful version:** PRs 1 to 7, with 30 days of data and one measured comparison.

## 14. Optional extensions
- **Redshift Serverless:** load the gold tables, run the same 5 queries, and compare time and cost with Athena. Needs the Paid plan, so set a usage limit first.
- **Incident SLA mart** using the public UCI incident log, for service management roles.
- **Data contracts:** publish and check a schema for each feed.
- **Local dbt tests** with Trino, to test models without AWS.

## 15. Main decisions

| Decision | Alternative | Reason |
|---|---|---|
| Athena | Redshift | In the Free plan, no idle cost |
| Glue | EMR | In the Free plan, no cluster |
| Airflow on the PC | Managed Airflow | Free. Limit: the PC must be on |
| Load by arrival date | Load by event date | Late data needs no special path |
| Rebuild changed shipments from all events | Update single columns | Correct in any arrival order |
| History from the change feed | dbt snapshots | Uses the real effective date |
| Hash keys | Number sequences | Same result on every rebuild |

## 16. Risks and limits

| Risk | Response |
|---|---|
| Unexpected AWS cost | Budget alerts, query limit, job timeout, `terraform destroy` |
| Iceberg commit conflicts | One writer at a time |
| Athena allows at most 100 partitions per write | Backfill in smaller ranges, or partition by month |
| Glue behaves differently from the PC | Same Iceberg version (1.7.1), and test on tiny data first |
| Generated data looks too clean | Use DataCo rates and add defects |

**Say openly:** the data is synthetic, one person built it, and Airflow isn't hosted. The truth check uses a manifest from the same project, so it proves the pipeline follows its rules, not that the rules match a real carrier.

## 17. Learning order

| Before PR | Learn |
|---|---|
| 2 | Event time against arrival time |
| 3 | Spark window functions, deduplication |
| 4 | Iceberg snapshots and MERGE |
| 5 | IAM roles, Terraform state, Glue pricing |
| 6 | SCD type 2, and joining to the version in force |
| 7 | Grain, accumulating snapshots, dbt incremental models |
| 8 | Airflow data intervals, retries, backfill |
| 9 | Partition pruning, file sizes |

For each one, write three sentences in your own words before starting the PR.

## 18. References
- [Iceberg in AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html)
- [Services by AWS plan](https://docs.aws.amazon.com/accounts/latest/reference/supported-services-sign-up-new.html)
- [dbt Athena settings](https://docs.getdbt.com/reference/resource-configs/athena-configs)
- [Optimizing Iceberg tables in Athena](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-data-optimization.html)
- [Glue pricing](https://aws.amazon.com/glue/pricing) and [Athena pricing](https://aws.amazon.com/athena/pricing/)
- [AWS free credits](https://aws.amazon.com/start-here/)
- [DataCo dataset](https://data.mendeley.com/datasets/8gx2fvg2k6/5)
