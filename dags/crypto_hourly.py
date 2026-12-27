"""Crypto Price Tracker: hourly CoinGecko -> S3 -> Glue -> Redshift -> checks.

A parallel task exports validated raw snapshots to a local Excel workbook.

Existing Airflow variable: crypto_bucket.
Optional variable: crypto_redshift_copy_role (attached IAM role ARN, or "default").
Authentication: existing AWS SDK credential chain; never put passwords in this DAG.
The workgroup's IAM-mapped DB user must have the required SQL privileges.

The stored fetched_at is the UTC Airflow interval start (snapshot bucket), not
the wall-clock time of the HTTP request. An existing raw object is reused so
a retry cannot silently replace historical observations with current prices.
"""

import json
import logging
import math
import os
import re
import time
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

import boto3
import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

API_URL = "https://api.coingecko.com/api/v3/coins/markets"
REGION = "ap-south-1"
WORKGROUP = "crypto-wg"
DATABASE = "dev"
EXPECTED_COINS = 20
FACT_TABLE = "crypto.fact_prices"
COLUMNS = "coin_id, symbol, name, price_usd, market_cap, volume_24h, fetched_at"
log = logging.getLogger(__name__)


def _interval_parts(data_interval_start):
    if data_interval_start is None:
        raise ValueError("Airflow did not provide data_interval_start")
    start = pendulum.instance(data_interval_start).in_timezone("UTC")
    return (
        start.strftime("%Y-%m-%d"),
        start.strftime("%H"),
        start.strftime("%Y-%m-%d %H:%M:%S"),
    )


def _copy_role_sql():
    role = Variable.get("crypto_redshift_copy_role", default_var="default").strip()
    if role.lower() == "default":
        return "default"
    if not re.fullmatch(r"arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+", role):
        raise ValueError(
            "crypto_redshift_copy_role must be default or a valid attached IAM role ARN"
        )
    return "'" + role + "'"


def _bucket():
    bucket = Variable.get("crypto_bucket").strip()
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("crypto_bucket is not a valid S3 bucket name")
    return bucket


def _redshift():
    return boto3.client("redshift-data", region_name=REGION)


def _wait_for_statement(client, statement_id, timeout_seconds=900):
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        detail = client.describe_statement(Id=statement_id)
        status = detail["Status"]
        if status == "FINISHED":
            return detail
        if status in {"FAILED", "ABORTED"}:
            # The Data API returns individual SQL errors for failed batch items.
            failures = [
                f'{s.get("Id", "?")}: {s.get("Error", "")}'
                for s in detail.get("SubStatements", [])
                if s.get("Error")
            ]
            raise RuntimeError(
                f'Redshift {status}: {detail.get("Error", "")}; '
                + "; ".join(failures)
            )
        time.sleep(3)
    # Prevent an unbounded query before allowing an Airflow retry.
    try:
        client.cancel_statement(Id=statement_id)
    except Exception:
        log.exception("Could not request cancellation for %s", statement_id)
    raise TimeoutError(f"Redshift statement {statement_id} timed out; cancellation requested")


def _hourly_sql(bucket, dt, hour, fetched_at, role):
    """All statements run in one Data API batch transaction.

    1. Copy exact Parquet object into a private temporary table.
    2. Reject malformed or incomplete snapshots before touching the fact table.
    3. Replace just the confirmed hour's snapshot, leaving every other hour alone.

    An intentional division-by-zero raises if the stage fails validation.
    This triggers batch rollback rather than deleting a previously valid hour.
    """
    parquet_uri = f"s3://{bucket}/curated/dt={dt}/hour={hour}/prices.parquet"
    return [
        f"CREATE TEMP TABLE crypto_hourly_stage (LIKE {FACT_TABLE})",
        f"""COPY crypto_hourly_stage ({COLUMNS})
FROM '{parquet_uri}'
IAM_ROLE {role}
FORMAT AS PARQUET""",
        f"""SELECT 1 / CASE
    WHEN COUNT(*) = {EXPECTED_COINS}
         AND COUNT(DISTINCT coin_id) = {EXPECTED_COINS}
         AND COUNT(fetched_at) = {EXPECTED_COINS}
         AND MIN(fetched_at) = TIMESTAMP '{fetched_at}'
         AND MAX(fetched_at) = TIMESTAMP '{fetched_at}'
         AND SUM(CASE WHEN coin_id IS NULL OR TRIM(coin_id) = ''
                        OR price_usd IS NULL OR price_usd <= 0
                      THEN 1 ELSE 0 END) = 0
    THEN 1 ELSE 0 END AS stage_validation
FROM crypto_hourly_stage""",
        f"""DELETE FROM {FACT_TABLE}
WHERE fetched_at = TIMESTAMP '{fetched_at}'""",
        f"""INSERT INTO {FACT_TABLE} ({COLUMNS})
SELECT {COLUMNS} FROM crypto_hourly_stage""",
    ]


EXCEL_PATH = Path("/opt/airflow/output/crypto_prices.xlsx")
EXCEL_HEADERS = (
    "coin_id", "symbol", "name", "price_usd",
    "market_cap", "volume_24h", "fetched_at",
)


def _write_excel_snapshot(content, expected_fetched_at, file_path=EXCEL_PATH):
    """Export a complete raw snapshot; replace the same hour on retry.

    The latest sheet always reflects the newest stored snapshot, even when
    an older hour is rerun. Write to a temporary file on the same volume
    before replacing the existing workbook.
    """
    from openpyxl import Workbook, load_workbook
    from openpyxl.styles import Font, PatternFill

    file_path = Path(file_path)
    if not file_path.parent.is_dir():
        raise FileNotFoundError(
            f"Missing Excel output directory: {file_path.parent}"
        )

    expected_time = datetime.fromisoformat(expected_fetched_at)
    records = [
        json.loads(line) for line in content.splitlines() if line.strip()
    ]
    incoming = {}
    for record in records:
        coin_id = record["coin_id"]
        fetched_at = datetime.fromisoformat(record["fetched_at"])
        price = record["price_usd"]
        if (
            not isinstance(coin_id, str) or not coin_id.strip()
            or isinstance(price, bool)
            or not isinstance(price, (int, float))
            or not math.isfinite(price) or price <= 0
            or fetched_at != expected_time
        ):
            raise ValueError(f"Invalid raw record for snapshot {expected_fetched_at}")
        identity = (coin_id, fetched_at)
        if identity in incoming:
            raise ValueError(f"Duplicate coin in snapshot: {coin_id}")
        incoming[identity] = (
            coin_id, record["symbol"], record["name"], price,
            record["market_cap"], record["volume_24h"], fetched_at,
        )

    if len(incoming) != EXPECTED_COINS:
        raise ValueError(
            f"Expected {EXPECTED_COINS} unique raw records; got {len(incoming)}"
        )

    history = {}
    if file_path.exists():
        previous = load_workbook(file_path, read_only=True)
        try:
            sheet = previous["Historical_Prices"]
            rows = sheet.iter_rows(values_only=True)
            if next(rows, None) != EXCEL_HEADERS:
                raise ValueError("Unexpected Historical_Prices headers")
            for row in rows:
                if not any(value is not None for value in row):
                    continue
                if len(row) != len(EXCEL_HEADERS) or not row[0] or not isinstance(row[6], datetime):
                    raise ValueError("Unexpected row in existing Historical_Prices")
                # Replace the complete incoming hour, not other hours.
                if row[6] != expected_time:
                    history[(row[0], row[6])] = row
        finally:
            previous.close()

    history.update(incoming)
    all_rows = sorted(history.values(), key=lambda row: (row[6], row[0]))
    if len(all_rows) > 1_048_575:
        raise ValueError("Historical_Prices exceeds the Excel worksheet row limit")
    newest_time = all_rows[-1][6]
    latest_rows = [row for row in all_rows if row[6] == newest_time]

    wb = Workbook()
    latest_sheet = wb.active
    latest_sheet.title = "Latest_Prices"
    history_sheet = wb.create_sheet("Historical_Prices")

    for sheet, rows in (
        (latest_sheet, latest_rows),
        (history_sheet, all_rows),
    ):
        sheet.append(EXCEL_HEADERS)
        for values in rows:
            sheet.append(values)
            row_number = sheet.max_row
            # API text is data, never an Excel formula.
            for column in (1, 2, 3):
                cell = sheet.cell(row_number, column)
                if isinstance(cell.value, str):
                    cell.data_type = "s"
            sheet.cell(row_number, 4).number_format = "#,##0.00######"
            sheet.cell(row_number, 5).number_format = "#,##0.00"
            sheet.cell(row_number, 6).number_format = "#,##0.00"
            sheet.cell(row_number, 7).number_format = "yyyy-mm-dd hh:mm:ss"

        for cell in sheet[1]:
            cell.font = Font(name="Calibri", bold=True, color="FFFFFF")
            cell.fill = PatternFill(fill_type="solid", fgColor="17365D")

        sheet.freeze_panes = "A2"
        sheet.auto_filter.ref = sheet.dimensions
        for column, width in zip("ABCDEFG", (22, 14, 25, 22, 24, 24, 24)):
            sheet.column_dimensions[column].width = width

    with NamedTemporaryFile(
        suffix=".xlsx", dir=file_path.parent, delete=False
    ) as temp:
        temp_path = Path(temp.name)

    try:
        wb.save(temp_path)
        os.replace(temp_path, file_path)
    finally:
        wb.close()
        temp_path.unlink(missing_ok=True)

    return len(latest_rows), len(all_rows)


@dag(
    dag_id="crypto_hourly",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": pendulum.duration(minutes=2)},
    tags=["crypto"],
)
def crypto_hourly():
    @task
    def extract_to_s3(data_interval_start=None) -> str:
        bucket = _bucket()
        dt, hour, fetched_at = _interval_parts(data_interval_start)
        key = f"raw/dt={dt}/hour={hour}/prices.json"
        s3 = S3Hook(aws_conn_id=None)

        # Do not fetch today's prices again for an already captured hour.
        if s3.check_for_key(key=key, bucket_name=bucket):
            log.info("Reusing existing snapshot s3://%s/%s", bucket, key)
            return key

        resp = requests.get(
            API_URL,
            params={
                "vs_currency": "usd",
                "order": "market_cap_desc",
                "per_page": EXPECTED_COINS,
                "page": 1,
            },
            timeout=30,
        )
        resp.raise_for_status()
        coins = resp.json()
        if not isinstance(coins, list) or not coins:
            raise ValueError("CoinGecko returned no valid list of data")

        lines = [
            json.dumps(
                {
                    "coin_id": c["id"],
                    "symbol": c["symbol"],
                    "name": c["name"],
                    "price_usd": c["current_price"],
                    "market_cap": c["market_cap"],
                    "volume_24h": c["total_volume"],
                    "fetched_at": fetched_at,
                }
            )
            for c in coins
        ]
        # Fail before writing a partial raw partition.
        if len(lines) != EXPECTED_COINS or len({c["id"] for c in coins}) != EXPECTED_COINS:
            raise ValueError(f"Expected {EXPECTED_COINS} unique coins from CoinGecko")
        s3.load_string("\n".join(lines), key=key, bucket_name=bucket, replace=False)
        log.info("Wrote %s rows to s3://%s/%s", len(lines), bucket, key)
        return key

    run_glue = GlueJobOperator(
        task_id="convert_to_parquet",
        job_name="crypto-json-to-parquet",
        script_args={
            "--bucket": "{{ var.value.crypto_bucket }}",
            "--dt": "{{ data_interval_start.strftime('%Y-%m-%d') }}",
            "--hour": "{{ data_interval_start.strftime('%H') }}",
        },
        region_name=REGION,
        aws_conn_id=None,
        wait_for_completion=True,
        verbose=False,
    )

    @task
    def load_to_redshift(data_interval_start=None):
        bucket = _bucket()
        dt, hour, fetched_at = _interval_parts(data_interval_start)
        key = f"curated/dt={dt}/hour={hour}/prices.parquet"
        if not S3Hook(aws_conn_id=None).check_for_key(key=key, bucket_name=bucket):
            raise FileNotFoundError(f"Missing curated file s3://{bucket}/{key}")
        client = _redshift()
        sqls = _hourly_sql(bucket, dt, hour, fetched_at, _copy_role_sql())
        result = client.batch_execute_statement(
            WorkgroupName=WORKGROUP,
            Database=DATABASE,
            Sqls=sqls,
            StatementName=f"crypto-hourly-{dt}-{hour}",
        )
        log.info("Submitted Redshift transaction: %s", result["Id"])
        _wait_for_statement(client, result["Id"])
        log.info("Committed verified snapshot for %s UTC", fetched_at)

    @task
    def validate_data_quality(data_interval_start=None):
        _, _, fetched_at = _interval_parts(data_interval_start)
        sql = f"""SELECT
    COUNT(*) AS rows_loaded,
    COUNT(DISTINCT coin_id) AS unique_coins,
    COALESCE(SUM(CASE WHEN coin_id IS NULL OR TRIM(coin_id) = ''
                     OR price_usd IS NULL OR price_usd <= 0
                     THEN 1 ELSE 0 END), 0) AS invalid_rows
FROM {FACT_TABLE}
WHERE fetched_at = TIMESTAMP '{fetched_at}'"""
        client = _redshift()
        statement = client.execute_statement(
            WorkgroupName=WORKGROUP,
            Database=DATABASE,
            Sql=sql,
            StatementName="crypto-hourly-quality-check",
        )
        _wait_for_statement(client, statement["Id"])
        records = client.get_statement_result(Id=statement["Id"])["Records"]
        if len(records) != 1:
            raise RuntimeError("Unexpected Redshift validation result")
        rows, unique_coins, invalid_rows = [int(field["longValue"]) for field in records[0]]
        if (rows, unique_coins, invalid_rows) != (EXPECTED_COINS, EXPECTED_COINS, 0):
            raise ValueError(
                f"Data quality failure at {fetched_at}: "
                f"rows={rows}, unique_coins={unique_coins}, invalid_rows={invalid_rows}"
            )
        log.info(
            "Validation passed at %s UTC: %d rows, %d unique coins, %d invalid rows",
            fetched_at, rows, unique_coins, invalid_rows,
        )

    @task(max_active_tis_per_dag=1)
    def update_excel(raw_key: str, data_interval_start=None):
        bucket = _bucket()
        dt, hour, fetched_at = _interval_parts(data_interval_start)
        expected_key = f"raw/dt={dt}/hour={hour}/prices.json"
        if raw_key != expected_key:
            raise ValueError(f"Unexpected raw snapshot key: {raw_key}")

        content = S3Hook(aws_conn_id=None).read_key(
            key=raw_key, bucket_name=bucket
        )
        latest_count, history_count = _write_excel_snapshot(content, fetched_at)
        log.info(
            "Excel updated at %s: %d latest rows, %d historical rows",
            EXCEL_PATH, latest_count, history_count,
        )

    extracted = extract_to_s3()

    # Shared extraction; independent Excel and warehouse branches.
    extracted >> run_glue >> load_to_redshift() >> validate_data_quality()
    update_excel(extracted)
    

crypto_hourly()
