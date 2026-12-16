"""Chicago Taxi Trips: bronze -> silver -> gold, one DAG run per month of the configured period.

Orchestration only: the logic lives in src/taxi_pipeline (ingestion, transforms, quality)
and jobs/ (PySpark entrypoints run with spark-submit).
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta

from airflow.exceptions import AirflowSkipException
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Asset, get_current_context, task

from taxi_pipeline.config import clamp_window, load_settings

SETTINGS = load_settings()
JOBS_DIR = "/opt/airflow/jobs"
WINDOW_START = "{{ ti.xcom_pull(task_ids='resolve_window')['start'] }}"
WINDOW_END = "{{ ti.xcom_pull(task_ids='resolve_window')['end'] }}"

BRONZE_TRIPS = Asset(name="bronze_taxi_trips", uri=f"s3://{SETTINGS.bronze_bucket}/taxi_trips")
SILVER_TRIPS = Asset(name="silver_taxi_trips", uri=f"s3://{SETTINGS.silver_bucket}/taxi_trips")
GOLD_KPIS = Asset(name="gold_kpis", uri=f"s3://{SETTINGS.gold_bucket}")


def spark_job(task_id: str, script: str, args: list[str] | None = None, **kwargs) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{JOBS_DIR}/{script}",
        application_args=args or [],
        conn_id="spark_default",
        name=f"taxi_{task_id}",
        driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "3g"),
        **kwargs,
    )


with DAG(
    dag_id="taxi_trips_medallion",
    description="Chicago Taxi Trips medallion pipeline (PySpark + Delta Lake on MinIO)",
    schedule="@monthly",
    start_date=datetime.combine(SETTINGS.period_start.replace(day=1), datetime.min.time()),
    end_date=datetime.combine(SETTINGS.period_end, datetime.min.time()),
    catchup=True,
    # Spark runs in local mode on one machine: one month at a time.
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["taxi", "medallion", "spark"],
) as dag:

    @task
    def resolve_window() -> dict[str, str]:
        """The month of this run, limited to the configured period: [start, end)."""
        month_start = get_current_context()["logical_date"].date().replace(day=1)
        next_month = (month_start + timedelta(days=32)).replace(day=1)
        window = clamp_window(month_start, next_month, load_settings())
        if window is None:
            raise AirflowSkipException(f"{month_start:%Y-%m} is outside the configured period")
        return {"start": window[0].isoformat(), "end": window[1].isoformat()}

    @task(retries=3, retry_delay=timedelta(minutes=2), outlets=[BRONZE_TRIPS])
    def ingest_bronze(window: dict[str, str]) -> dict:
        """Land the raw CSV files of the window in the bronze bucket, verified against the source."""
        from taxi_pipeline.ingestion.bronze import ingest_window

        return ingest_window(date.fromisoformat(window["start"]), date.fromisoformat(window["end"]), load_settings())

    @task
    def check_bronze(window: dict[str, str]) -> dict:
        """Quality gate: every day is present and matches the source row count."""
        from taxi_pipeline.ingestion.bronze import check_window

        return check_window(date.fromisoformat(window["start"]), date.fromisoformat(window["end"]), load_settings())

    window = resolve_window()
    bronze = ingest_bronze(window)
    bronze_ok = check_bronze(window)

    window_args = ["--start", WINDOW_START, "--end", WINDOW_END]
    silver = spark_job("silver_trips", "silver_trips.py", window_args, outlets=[SILVER_TRIPS])
    silver_ok = spark_job("check_silver", "quality_checks.py", ["--layer", "silver", *window_args])
    reference = spark_job("reference_data", "reference_data.py")
    gold = spark_job("gold_kpis", "gold_kpis.py", outlets=[GOLD_KPIS])
    gold_ok = spark_job("check_gold", "quality_checks.py", ["--layer", "gold"])

    bronze >> bronze_ok >> silver >> silver_ok >> gold >> gold_ok
    window >> reference >> gold
