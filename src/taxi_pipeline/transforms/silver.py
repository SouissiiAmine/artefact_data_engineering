"""Bronze -> silver transformations. Pure functions (DataFrame in, DataFrame out), no I/O."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS"
MONEY = T.DecimalType(10, 2)
MONEY_COLUMNS = ["fare", "tips", "tolls", "extras", "trip_total"]

# Thresholds calibrated on Q1 2023 (see README): they only remove physically impossible trips.
MAX_TRIP_SECONDS = 24 * 3600
MAX_TRIP_MILES = 500
MAX_TRIP_TOTAL = 1000

# Tips are only recorded for electronic payments (cash tips are not reported to the city).
ELECTRONIC_PAYMENTS = ["Credit Card", "Mobile", "Prcard"]
AIRPORT_COMMUNITY_AREAS = [56, 76]  # Midway (Garfield Ridge), O'Hare


def _text(name: str) -> Column:
    trimmed = F.trim(F.col(name))
    return F.when(trimmed != "", trimmed)


def _number(name: str, dtype: str | T.DataType) -> Column:
    return F.col(name).cast("double").cast(dtype)


def parse_trips(raw: DataFrame) -> DataFrame:
    """Type and normalise the raw string columns. An unparseable value becomes null."""
    return raw.select(
        _text("trip_id").alias("trip_id"),
        _text("taxi_id").alias("taxi_id"),
        F.to_timestamp("trip_start_timestamp", TIMESTAMP_FORMAT).alias("trip_start_timestamp"),
        F.to_timestamp("trip_end_timestamp", TIMESTAMP_FORMAT).alias("trip_end_timestamp"),
        _number("trip_seconds", "int").alias("trip_seconds"),
        F.col("trip_miles").cast("double").alias("trip_miles"),
        _text("pickup_census_tract").alias("pickup_census_tract"),
        _text("dropoff_census_tract").alias("dropoff_census_tract"),
        _number("pickup_community_area", "int").alias("pickup_community_area"),
        _number("dropoff_community_area", "int").alias("dropoff_community_area"),
        *[F.col(c).cast(MONEY).alias(c) for c in MONEY_COLUMNS],
        F.coalesce(_text("payment_type"), F.lit("Unknown")).alias("payment_type"),
        F.coalesce(_text("company"), F.lit("Unknown")).alias("company"),
        # The *_centroid_location WKT columns duplicate latitude/longitude and are dropped.
        F.col("pickup_centroid_latitude").cast("double").alias("pickup_latitude"),
        F.col("pickup_centroid_longitude").cast("double").alias("pickup_longitude"),
        F.col("dropoff_centroid_latitude").cast("double").alias("dropoff_latitude"),
        F.col("dropoff_centroid_longitude").cast("double").alias("dropoff_longitude"),
        F.col("trip_date"),
    )


def rejection_rules() -> dict[str, Column]:
    """Rule name -> condition that is true when the row is invalid.

    Null community areas, zero miles or a trip_total different from the sum of its parts are
    frequent in the source and legitimate (trips outside Chicago, meter not reporting distance,
    fees not itemised), so they are kept.
    """
    c = F.col
    return {
        "missing_trip_id": c("trip_id").isNull(),
        "missing_start_timestamp": c("trip_start_timestamp").isNull(),
        "start_outside_partition": F.to_date("trip_start_timestamp") != c("trip_date"),
        "end_before_start": c("trip_end_timestamp") < c("trip_start_timestamp"),
        "missing_trip_seconds": c("trip_seconds").isNull(),
        "invalid_trip_seconds": (c("trip_seconds") < 0) | (c("trip_seconds") > MAX_TRIP_SECONDS),
        "invalid_trip_miles": c("trip_miles").isNull() | (c("trip_miles") < 0) | (c("trip_miles") > MAX_TRIP_MILES),
        "missing_trip_total": c("trip_total").isNull(),
        "negative_amount": F.least(*[c(m) for m in MONEY_COLUMNS]) < 0,
        "excessive_trip_total": c("trip_total") > MAX_TRIP_TOTAL,
    }


def flag_rejects(trips: DataFrame) -> DataFrame:
    """Add `reject_reasons` (array of rule names, empty when the row is valid)."""
    # Deterministic choice of the row kept among duplicates of a trip_id.
    duplicates = Window.partitionBy("trip_id").orderBy(
        F.col("trip_start_timestamp").asc_nulls_last(), F.col("taxi_id").asc_nulls_last()
    )
    rules = {**rejection_rules(), "duplicate_trip_id": F.col("_rank") > 1}
    reasons = F.array(*[F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()])
    return (
        trips.withColumn("_rank", F.row_number().over(duplicates))
        .withColumn("reject_reasons", F.filter(reasons, lambda r: r.isNotNull()))
        .drop("_rank")
    )


def split_valid_rejected(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Every input row ends in exactly one of the two outputs: nothing is silently dropped."""
    is_valid = F.size("reject_reasons") == 0
    return flagged.where(is_valid).drop("reject_reasons"), flagged.where(~is_valid)


def enrich_trips(valid: DataFrame) -> DataFrame:
    """Derived columns used by the gold layer."""
    hours = F.col("trip_seconds") / 3600
    return (
        valid.withColumn("trip_month", F.date_format("trip_date", "yyyy-MM"))
        .withColumn("pickup_hour", F.hour("trip_start_timestamp"))
        # 1 = Monday ... 7 = Sunday (Spark's dayofweek starts on Sunday)
        .withColumn("day_of_week", ((F.dayofweek("trip_date") + 5) % 7) + 1)
        .withColumn("duration_min", F.round(F.col("trip_seconds") / 60, 2))
        .withColumn("avg_speed_mph", F.when(F.col("trip_seconds") > 0, F.round(F.col("trip_miles") / hours, 2)))
        .withColumn(
            "tip_pct",
            F.when(
                F.col("payment_type").isin(ELECTRONIC_PAYMENTS) & (F.col("fare") > 0),
                F.round((F.col("tips") / F.col("fare") * 100).cast("double"), 2),
            ),
        )
        .withColumn(
            "is_airport_pickup",
            F.coalesce(F.col("pickup_community_area").isin(AIRPORT_COMMUNITY_AREAS), F.lit(False)),
        )
    )


def clean_trips(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Full bronze -> silver logic: (valid enriched trips, rejected trips with their reasons)."""
    valid, rejected = split_valid_rejected(flag_rejects(parse_trips(raw)))
    return enrich_trips(valid), rejected
