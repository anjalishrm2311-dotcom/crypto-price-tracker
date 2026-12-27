# Crypto Price Tracker | End-to-End AWS Data Pipeline

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20Redshift-FF9900)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-Desktop-F2C811)
![Excel](https://img.shields.io/badge/Microsoft%20Excel-openpyxl-217346)

**An automated cryptocurrency market-data pipeline that ingests hourly snapshots, stores raw and curated data in AWS, validates warehouse loads, exports an Excel workbook, and delivers analytical insights through Power BI.**

## Project overview

This project demonstrates an end-to-end data engineering workflow using the CoinGecko public market-data API, Apache Airflow, Docker, Amazon S3, AWS Glue, Amazon Redshift Serverless, Microsoft Excel and Power BI.

The pipeline collects the top 20 cryptocurrencies by market capitalization on each successful hourly ingestion. It preserves historical observations, converts JSON to analytics-friendly Parquet, updates the warehouse and workbook, and calculates daily price metrics. The reporting layer provides market analysis and ingestion monitoring.

## Architecture

![Crypto Price Tracker architecture](docs/architecture.png)

```mermaid
flowchart LR
    A[CoinGecko API] --> B[Airflow: extract_to_s3]
    B --> C[Amazon S3: raw JSON]
    C --> D[Airflow: update_excel]
    D --> E[Local Excel workbook]
    C --> F[AWS Glue]
    F --> G[Amazon S3: curated Parquet]
    G --> H[Redshift: fact_prices]
    H -.-> I[Airflow: data quality validation]
    H --> J[Daily aggregation]
    J --> K[Redshift: agg_daily_prices]
    H --> L[Power BI Desktop]
    K --> L
```

The Airflow scheduler and Celery worker run locally in Docker. S3, Glue and Redshift operate in AWS; Excel and Power BI remain local reporting outputs.

## Technology stack

| Component | Technology | Responsibility |
|---|---|---|
| Data source | CoinGecko REST API | Hourly USD market snapshots |
| Orchestration | Apache Airflow 2.10.5 | Scheduling, dependencies and retries |
| Local execution | Docker Compose | Airflow, PostgreSQL metadata DB and Redis broker |
| Storage | Amazon S3 | Date/hour partitioned raw and curated data |
| Transformation | AWS Glue, pandas, PyArrow | Cleaning, deduplication and Parquet conversion |
| Warehouse | Amazon Redshift Serverless, SQL | Fact loading, quality validation and daily aggregation |
| Application libraries | Python, boto3, requests, openpyxl | API ingestion, AWS integration and Excel export |
| Analytics | Power BI Desktop | Interactive reporting and DAX calculations |

## Pipeline workflow

### Hourly DAG: `crypto_hourly`

Schedule: `@hourly`

| Task | Purpose |
|---|---|
| `extract_to_s3` | Fetch a 20-coin snapshot and save raw newline-delimited JSON to S3. Reuse an existing snapshot on retry. |
| `update_excel` | Read the same raw snapshot and update the latest and historical worksheets independently of the warehouse branch. |
| `convert_to_parquet` | Trigger the Glue job and write cleaned Parquet to the curated S3 partition. |
| `load_to_redshift` | Load the exact hourly Parquet file through a temporary stage and replace that hour's fact records in a transaction. |
| `validate_data_quality` | Verify 20 rows, 20 distinct coins and no invalid price/identity values in the loaded snapshot. |

A successful full day of uninterrupted hourly collection can produce up to 480 observations (20 coins × 24 hours). Actual record counts depend on scheduler availability, source availability and successful task execution.

### Daily DAG: `crypto_daily`

Schedule: `0 1 * * *` — 01:00 UTC (06:30 IST).

The `aggregate_daily_prices` task reads existing hourly records for the previous UTC calendar day:

- Open: earliest observed price for a coin.
- High and low: highest and lowest observed prices.
- Close: latest observed price.
- Average volume: average of the observed rolling 24-hour volume values.
- Moving average: average of available daily closing prices in the trailing seven calendar days.

The task replaces only the target day's aggregate rows and recomputes affected moving averages. It skips dates with no source facts and supports a manual date override, for example:

```json
{"price_date": "YYYY-MM-DD"}
```

Supply an actual calendar date in place of the placeholder. Aggregating the current day manually produces provisional values.

## Data model

| Table | Grain | Key fields |
|---|---|---|
| `crypto.fact_prices` | One row per coin per captured hour | `coin_id`, `fetched_at` |
| `crypto.agg_daily_prices` | One row per coin per observed UTC date | `coin_id`, `price_date` |
| `crypto.stg_prices` | Legacy staging table | Retained for compatibility with the original implementation |

The fact table stores coin identity, symbol, name, USD price, market capitalization, 24-hour volume and snapshot timestamp. The daily aggregate stores the price date, coin ID, OHLC, average volume and seven-day moving average.

The `fetched_at` field represents the UTC Airflow data-interval start used to label the snapshot, not the exact wall-clock time of the API request. Since the source endpoint returns current prices, missing historical hours are not reconstructed.

### S3 storage layout

```text
s3://YOUR_BUCKET/
├── raw/
│   └── dt=YYYY-MM-DD/hour=HH/prices.json
└── curated/
    └── dt=YYYY-MM-DD/hour=HH/prices.parquet
```

## Microsoft Excel integration

The hourly DAG writes a workbook to `output/crypto_prices.xlsx` with two worksheets:

| Worksheet | Content |
|---|---|
| `Latest_Prices` | The newest captured 20-coin snapshot |
| `Historical_Prices` | All successfully exported hourly snapshots |

The workbook uses formatted headers, column filters, precision-aware numeric formatting and retry-safe replacement of the same hourly snapshot. If an older snapshot is rerun, the latest sheet still reflects the newest stored hour. Keep the workbook closed while Airflow updates it.

![Excel latest prices](docs/screenshots/excel-latest-prices.png)

![Excel historical prices](docs/screenshots/excel-historical-prices.png)

## Power BI dashboard

Power BI Desktop consumes the hourly fact and daily aggregate tables in import mode. The report is organized into three pages:

### Market Overview

Market prices, capitalization, volume and comparative cryptocurrency insights.

![Market Overview](docs/screenshots/market-overview.png)

### Price Analysis

Focus-coin closing prices, moving averages, OHLC metrics and indexed coin comparisons across selected dates.

![Price Analysis](docs/screenshots/price-analysis.png)

### Data Monitoring

Report-level visibility into collected data, ingestion history and snapshot coverage.

![Data Monitoring](docs/screenshots/data-monitoring.png)

The dashboard is refreshed manually in Power BI Desktop. The original report binary and template remain private because they include account-specific connection metadata. Screenshots are provided here as portfolio evidence; an independently recreatable Power BI report file is not included.

## Data quality and reliability

- Validate that each new source snapshot contains 20 unique coin IDs.
- Remove invalid/nonpositive prices and duplicate observations during Glue transformation.
- Validate the staged Parquet records before replacing warehouse facts.
- Replace hourly facts transactionally to avoid duplicating records on retry.
- Read-only SQL checks for incomplete snapshots, duplicate keys, invalid OHLC values, coverage between fact and aggregate tables, and missing moving averages.
- Write the Excel workbook to a temporary file before replacing the last successful output.
- Limit active DAG runs to prevent concurrent writes by overlapping instances of the same DAG.
- Retry transient task errors and preserve raw snapshots for repeatable processing.

A daily aggregate can include more than 20 coins if the top-20 rankings change between hourly snapshots.

### Airflow execution

![Hourly DAG execution](docs/screenshots/airflow-hourly.png)

![Daily DAG execution](docs/screenshots/airflow-daily.png)

In the original local implementation, the hourly workflow was observed completing all five tasks successfully, the Excel latest sheet contained 20 rows, Redshift returned daily aggregate rows, and the Power BI data refresh was confirmed. These are functional validation observations, not performance or uptime benchmarks.

## Repository structure

```text
crypto-price-tracker/
├── dags/
│   ├── crypto_hourly.py
│   └── crypto_daily.py
├── glue/
│   └── json_to_parquet.py
├── sql/
│   ├── create_tables.sql
│   └── data_quality_checks.sql
├── docs/
│   ├── architecture.png
│   └── screenshots/
│       ├── market-overview.png
│       ├── price-analysis.png
│       ├── data-monitoring.png
│       ├── airflow-hourly.png
│       ├── airflow-daily.png
│       ├── excel-latest-prices.png
│       └── excel-historical-prices.png
├── Dockerfile
├── docker-compose.yaml
├── .env.example
├── .gitignore
└── README.md
```

The `output/`, `logs/`, `data/` and `plugins/` runtime folders can be created locally. Empty folders need not be committed. The generated Excel workbook is not a required tracked artifact.

## Reproduce the pipeline

This is a local-development portfolio project, not a one-click AWS deployment. AWS resources and permissions must be configured separately. The public Compose template is credential-free and was statically checked; it has not been run as a separate fresh deployment.

### 1. Prerequisites

- Docker Desktop with Docker Compose v2.
- AWS account and an approved, least-privilege AWS profile with access to the project's S3, Glue and Redshift resources.
- Amazon S3 bucket for raw and curated objects.
- AWS Glue Python shell job configured with the script in `glue/json_to_parquet.py`, required dependencies (pandas/PyArrow) and appropriate permissions.
- Amazon Redshift Serverless workgroup, database and an associated IAM role authorized to read curated S3 objects.
- Power BI Desktop and Excel (optional reporting tools).

Create the Glue job and Redshift resources in the same chosen AWS region. The Redshift Data API caller needs the intended database permissions to create temporary stages, query facts, and insert, delete or update the project tables. Avoid broad IAM policies or public database access rules.

### 2. Set up Redshift

Open your chosen Redshift database in Query Editor V2 and execute:

```text
sql/create_tables.sql
```

The SQL recreates the logical schema using Redshift's default physical design settings. It does not delete existing tables or data.

### 3. Configure local settings

From the cloned or downloaded repository, create the local environment file:

```powershell
Copy-Item .env.example .env
```

Edit `.env` locally using your own values:

| Variable | Value |
|---|---|
| `POSTGRES_PASSWORD` | Long, random URL-safe password for the local metadata database |
| `AIRFLOW_FERNET_KEY` | Valid generated Fernet key |
| `AIRFLOW_WEBSERVER_SECRET_KEY` | Separate random webserver secret |
| `AWS_CONFIG_DIR` | Absolute path to your local AWS profile directory |
| `AWS_PROFILE` | Name of your approved AWS profile |
| `CRYPTO_BUCKET` | Your S3 bucket name |
| `CRYPTO_REDSHIFT_COPY_ROLE` | Attached role ARN, or `default` if configured appropriately |

Generation commands are included as comments in `.env.example`. Never commit the resulting `.env` file or AWS credential files.

Review the `REGION`, `WORKGROUP`, `DATABASE` constants in both DAGs, and the hourly Glue job name. Set them to your own AWS resources and align the worker's AWS region in `docker-compose.yaml`. The repository does not need your actual account identifiers or server hostname.

Authenticate on the host first. The Compose template mounts the AWS profile directory read-only on the worker. Profile types that require credential refresh or external login helpers may need additional local configuration.

### 4. Start the local development environment

Use a fresh project directory and metadata database; do not reuse or upgrade an existing Airflow database volume using this template.

```powershell
docker compose up -d --build
docker compose ps -a
```

The template uses PostgreSQL 16 and Redis 7.4, while retaining the Airflow 2.10.5 project image. It exposes the Airflow web UI on localhost only.

When the database migration and webserver are ready, create a local administrator once:

```powershell
docker compose exec airflow-webserver airflow users create --username admin --firstname Local --lastname Admin --email admin@example.invalid --role Admin --use-random-password
```

Keep the generated password private. Open [Airflow](http://localhost:8080) and verify the DAGs:

```powershell
docker compose exec scheduler airflow dags list-import-errors
docker compose exec scheduler airflow tasks list crypto_hourly
docker compose exec scheduler airflow tasks list crypto_daily
```

New DAGs are paused by default. Enable the hourly DAG only when the AWS resources and permissions are ready. Allow the scheduled run to complete, or trigger one test run. Verify five successful hourly tasks, the workbook and Redshift fact rows. Then test the daily DAG using a date with available hourly records.

### 5. Verify the warehouse

Run the read-only queries in:

```text
sql/data_quality_checks.sql
```

The checks distinguish snapshot counts from all-time and daily distinct-coin counts.

### 6. Connect reporting tools

- Open `output/crypto_prices.xlsx` to inspect recent and historical snapshots.
- In your own Power BI Desktop report, connect to your Redshift Serverless endpoint using your own authorized connection and select the fact and aggregate tables.
- Refresh the report manually when the warehouse data changes. Restrict any required direct database access to authorized clients rather than opening the database to the entire internet.

## Limitations and operational notes

- Airflow runs locally. Scheduled ingestion requires the laptop and Docker services to be running.
- `catchup=False` prevents automatic historical backfill; a live market snapshot is not a substitute for missing historical prices.
- Daily OHLC represents observed hourly samples, not exchange tick-level prices.
- Excel historical export starts when its task is first enabled and is not a complete backfill of S3 history.
- Power BI import-mode refresh is manual; Power BI Service and scheduled refresh are not configured.
- A complete end-to-end deployment requires AWS resources that this repository does not provision.
- AWS Glue, S3 and Redshift usage may incur charges. Pause DAGs when not actively testing. Stop local containers with `docker compose stop`; manage any remaining AWS resources and charges separately. Do not delete persistent database volumes unless you intend to lose the local Airflow metadata.

## Security and public sharing

Never commit access keys, tokens, passwords, live account-specific endpoints, raw `.env` files, local credential directories, Power BI binaries/templates or model caches. The environment example uses placeholders; the public dashboard evidence is screenshots only. Review screenshot contents before publishing.

## Author

**Anjali Sharma** — Data Science and Data Engineering portfolio project.

This project is for educational analysis and engineering demonstration, not investment recommendations.
