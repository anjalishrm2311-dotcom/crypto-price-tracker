"""Crypto Price Tracker: aggregate hourly Redshift facts into UTC daily prices.

Scheduled runs at 01:00 UTC aggregate the prior calendar day.
Optional manual run configuration: {"price_date": "YYYY-MM-DD"}.
The hourly DAG is solely responsible for loading crypto.fact_prices.
"""
import logging
import time
from datetime import date

import boto3
import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.python import get_current_context

REGION = "ap-south-1"
WORKGROUP = "crypto-wg"
DATABASE = "dev"
FACT_TABLE = "crypto.fact_prices"
AGG_TABLE = "crypto.agg_daily_prices"
log = logging.getLogger(__name__)


def _target_date(data_interval_end, override=None):
    if override is not None:
        if not isinstance(override, str):
            raise ValueError("price_date must be YYYY-MM-DD")
        parsed = date.fromisoformat(override)
        if parsed.isoformat() != override:
            raise ValueError("price_date must be YYYY-MM-DD")
        if parsed > pendulum.now("UTC").date():
            raise ValueError("price_date cannot be in the future")
        return parsed.isoformat()
    if data_interval_end is None:
        raise ValueError("Airflow did not provide data_interval_end")
    return pendulum.instance(data_interval_end).in_timezone("UTC").subtract(days=1).date().isoformat()


def _wait_for_statement(client, statement_id, timeout_seconds=900):
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        detail = client.describe_statement(Id=statement_id)
        status = detail["Status"]
        if status == "FINISHED":
            return detail
        if status in {"FAILED", "ABORTED"}:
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
    try:
        client.cancel_statement(Id=statement_id)
    except Exception:
        log.exception("Could not request cancellation for %s", statement_id)
    raise TimeoutError(f"Redshift statement {statement_id} timed out")


def _day_filter(day):
    # The date is validated before it is interpolated into SQL.
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise ValueError("Invalid aggregation date")
    return (
        f"fetched_at >= DATE '{day}' "
        f"AND fetched_at < DATEADD(day, 1, DATE '{day}')"
    )


def _daily_sql(day):
    """All statements are submitted in a single batch transaction.

    Validate the staged fact rows before replacing only the target day.
    Recompute the target day's and six subsequent days' moving averages,
    since a corrected historical observation can affect those dates.
    """
    where = _day_filter(day)
    return [
        f"""CREATE TEMP TABLE crypto_daily_stage AS
SELECT coin_id, price_usd, volume_24h, fetched_at
FROM {FACT_TABLE}
WHERE {where}""",
        # Deliberately raise an error if data is empty, duplicated or invalid.
        """SELECT 1 / CASE
    WHEN COUNT(*) > 0 AND MAX(n) = 1 AND SUM(invalid_rows) = 0
    THEN 1 ELSE 0 END AS stage_validation
FROM (
    SELECT coin_id, fetched_at, COUNT(*) AS n,
           SUM(CASE WHEN coin_id IS NULL OR TRIM(coin_id) = ''
                         OR price_usd IS NULL OR price_usd <= 0
                    THEN 1 ELSE 0 END) AS invalid_rows
    FROM crypto_daily_stage
    GROUP BY coin_id, fetched_at
) checks""",
        f"DELETE FROM {AGG_TABLE} WHERE price_date = DATE '{day}'",
        f"""INSERT INTO {AGG_TABLE}
(price_date, coin_id, open_price, high_price, low_price, close_price, avg_volume)
WITH ranked AS (
    SELECT coin_id, price_usd, volume_24h,
           ROW_NUMBER() OVER (
               PARTITION BY coin_id ORDER BY fetched_at ASC
           ) AS rn_first,
           ROW_NUMBER() OVER (
               PARTITION BY coin_id ORDER BY fetched_at DESC
           ) AS rn_last
    FROM crypto_daily_stage
)
SELECT DATE '{day}', coin_id,
       MAX(CASE WHEN rn_first = 1 THEN price_usd END),
       MAX(price_usd),
       MIN(price_usd),
       MAX(CASE WHEN rn_last = 1 THEN price_usd END),
       AVG(volume_24h)
FROM ranked
GROUP BY coin_id""",
        f"""UPDATE {AGG_TABLE}
SET ma_7d = m.ma
FROM (
    SELECT a.coin_id, a.price_date, AVG(h.close_price) AS ma
    FROM {AGG_TABLE} a
    JOIN {AGG_TABLE} h
      ON h.coin_id = a.coin_id
     AND h.price_date >= DATEADD(day, -6, a.price_date)
     AND h.price_date <= a.price_date
    WHERE a.price_date >= DATE '{day}'
      AND a.price_date <= DATEADD(day, 6, DATE '{day}')
    GROUP BY a.coin_id, a.price_date
) m
WHERE {AGG_TABLE}.coin_id = m.coin_id
  AND {AGG_TABLE}.price_date = m.price_date""",
    ]


@dag(
    dag_id="crypto_daily",
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    params={
        "price_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Optional UTC date to aggregate. Leave blank for the previous day.",
        )
    },
    tags=["crypto", "redshift"],
)
def crypto_daily():
    @task
    def aggregate_daily_prices():
        context = get_current_context()
        conf = context["dag_run"].conf or {}
        override = conf.get("price_date", context["params"].get("price_date"))
        day = _target_date(context["data_interval_end"], override)
        client = boto3.client("redshift-data", region_name=REGION)
        log.info("Aggregating UTC price date: %s", day)

        # Empty days are possible when the local Airflow stack was offline.
        # Skip rather than delete an existing aggregate for an empty date.
        result = client.execute_statement(
            WorkgroupName=WORKGROUP,
            Database=DATABASE,
            Sql=f"SELECT COUNT(*) FROM {FACT_TABLE} WHERE {_day_filter(day)}",
            StatementName="crypto-daily-source-count",
        )
        _wait_for_statement(client, result["Id"])
        rows = client.get_statement_result(Id=result["Id"])["Records"]
        count = int(rows[0][0]["longValue"])
        if count == 0:
            raise AirflowSkipException(
                f"No hourly facts for {day} UTC; existing aggregates preserved"
            )

        if day == pendulum.now("UTC").date().isoformat():
            log.warning("Aggregating a partial current UTC day; results are provisional")

        result = client.batch_execute_statement(
            WorkgroupName=WORKGROUP,
            Database=DATABASE,
            Sqls=_daily_sql(day),
            StatementName=f"crypto-daily-{day}",
        )
        _wait_for_statement(client, result["Id"])
        log.info("Committed daily aggregation for %s from available hourly facts", day)

    aggregate_daily_prices()


crypto_daily()
