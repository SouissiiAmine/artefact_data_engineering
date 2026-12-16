"""Data-quality checks run after the silver and gold loads.

A failed "error" check fails the Airflow task and blocks downstream layers.
A failed "warn" check is only logged. Every result is appended to gold/data_quality_results.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_pipeline.config import Settings
from taxi_pipeline.lake import read_bronze_trips, read_delta, window_filter

RESULTS_TABLE = "data_quality_results"
REJECTED_RATIO_WARN = 0.05
REJECTED_RATIO_ERROR = 0.20


@dataclass
class CheckResult:
    layer: str
    check_name: str
    passed: bool
    severity: str  # "error" or "warn"
    observed: str
    expected: str
    scope: str


def _result(layer: str, name: str, passed: bool, observed, expected, scope: str, severity="error") -> CheckResult:
    return CheckResult(layer, name, bool(passed), severity, str(observed), str(expected), scope)


def silver_checks(spark: SparkSession, settings: Settings, start: date, end_exclusive: date) -> list[CheckResult]:
    scope = f"{start}..{end_exclusive}"
    where = window_filter(start, end_exclusive)
    silver = read_delta(spark, settings.silver_trips_uri).where(where)
    rejected = read_delta(spark, settings.silver_rejected_uri).where(where)

    n_bronze = read_bronze_trips(spark, settings, start, end_exclusive).count()
    n_silver, n_rejected = silver.count(), rejected.count()
    stats = silver.agg(
        F.countDistinct("trip_id").alias("ids"),
        F.countDistinct("trip_date").alias("days"),
        F.sum(
            (
                F.col("trip_id").isNull()
                | F.col("trip_start_timestamp").isNull()
                | F.col("trip_seconds").isNull()
                | F.col("trip_total").isNull()
            ).cast("int")
        ).alias("null_keys"),
    ).first()
    ratio = n_rejected / n_bronze if n_bronze else 0.0
    expected_days = (end_exclusive - start).days

    def check(name, passed, observed, expected, severity="error"):
        return _result("silver", name, passed, observed, expected, scope, severity)

    return [
        check("bronze_rows_equal_silver_plus_rejected", n_bronze == n_silver + n_rejected,
              f"{n_silver} + {n_rejected}", n_bronze),
        check("trip_id_is_unique", stats["ids"] == n_silver, stats["ids"], n_silver),
        check("key_columns_not_null", (stats["null_keys"] or 0) == 0, stats["null_keys"] or 0, 0),
        check("every_day_has_trips", stats["days"] == expected_days, stats["days"], expected_days),
        check("rejected_ratio_below_error_threshold", ratio <= REJECTED_RATIO_ERROR,
              f"{ratio:.4f}", f"<= {REJECTED_RATIO_ERROR}"),
        check("rejected_ratio_below_warn_threshold", ratio <= REJECTED_RATIO_WARN,
              f"{ratio:.4f}", f"<= {REJECTED_RATIO_WARN}", severity="warn"),
    ]  # fmt: skip


def gold_checks(spark: SparkSession, settings: Settings) -> list[CheckResult]:
    silver = read_delta(spark, settings.silver_trips_uri).agg(
        F.count("*").alias("trips"), F.sum("trip_total").alias("revenue")
    ).first()
    daily = read_delta(spark, settings.gold_uri("daily_kpis")).agg(
        F.sum("trips").alias("trips"),
        F.sum("total_revenue").alias("revenue"),
        F.count("*").alias("days"),
        (F.datediff(F.max("trip_date"), F.min("trip_date")) + 1).alias("span"),
        F.min("total_revenue").alias("min_revenue"),
    ).first()
    zones = read_delta(spark, settings.gold_uri("pickup_zone_kpis")).agg(F.sum("trips").alias("trips")).first()
    hours = read_delta(spark, settings.gold_uri("hourly_demand")).agg(F.sum("trips").alias("trips")).first()

    def check(name, passed, observed, expected):
        return _result("gold", name, passed, observed, expected, "full")

    return [
        check("daily_trips_equal_silver", daily["trips"] == silver["trips"], daily["trips"], silver["trips"]),
        check("daily_revenue_equal_silver", daily["revenue"] == silver["revenue"], daily["revenue"], silver["revenue"]),
        check("no_missing_day", daily["days"] == daily["span"], daily["days"], daily["span"]),
        check("no_negative_daily_revenue", daily["min_revenue"] >= 0, daily["min_revenue"], ">= 0"),
        check("zone_trips_equal_silver", zones["trips"] == silver["trips"], zones["trips"], silver["trips"]),
        check("hourly_trips_equal_silver", hours["trips"] == silver["trips"], hours["trips"], silver["trips"]),
    ]


def results_frame(spark: SparkSession, results: list[CheckResult]) -> DataFrame:
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    return spark.createDataFrame(
        [{**asdict(r), "checked_at": checked_at} for r in results],
        "layer string, check_name string, passed boolean, severity string, observed string, "
        "expected string, scope string, checked_at timestamp",
    )


def publish_and_enforce(spark: SparkSession, settings: Settings, results: list[CheckResult]) -> None:
    """Store the results, print them, and fail when an "error" check did not pass."""
    results_frame(spark, results).coalesce(1).write.format("delta").mode("append").save(
        settings.gold_uri(RESULTS_TABLE)
    )
    for r in results:
        status = "PASS" if r.passed else ("WARN" if r.severity == "warn" else "FAIL")
        print(f"[{status}] {r.layer}.{r.check_name}: observed={r.observed} expected={r.expected} ({r.scope})")
    failed = [r.check_name for r in results if not r.passed and r.severity == "error"]
    if failed:
        raise SystemExit(f"Data quality checks failed: {failed}")
