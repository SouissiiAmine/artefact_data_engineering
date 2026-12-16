"""Read/write helpers for the datalake layers (the only place that knows about file formats)."""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from taxi_pipeline.config import Settings
from taxi_pipeline.ingestion.soda import COLUMNS

# Bronze is read as text only: typing is a silver concern, and nothing is lost on a bad value.
RAW_TRIPS_SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in COLUMNS])


def window_filter(start: date, end_exclusive: date) -> str:
    return f"trip_date >= '{start.isoformat()}' AND trip_date < '{end_exclusive.isoformat()}'"


def read_bronze_trips(spark: SparkSession, settings: Settings, start: date, end_exclusive: date) -> DataFrame:
    """Raw trips of [start, end_exclusive): 23 string columns + trip_date from the folder name."""
    return (
        spark.read.schema(RAW_TRIPS_SCHEMA)
        .option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .csv(settings.bronze_trips_uri)
        .withColumn("trip_date", F.col("trip_date").cast("date"))
        .where(window_filter(start, end_exclusive))
    )


def read_delta(spark: SparkSession, uri: str) -> DataFrame:
    return spark.read.format("delta").load(uri)


def overwrite_delta(df: DataFrame, uri: str) -> None:
    """Full refresh of a small table."""
    df.coalesce(1).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(uri)


def overwrite_delta_window(df: DataFrame, uri: str, start: date, end_exclusive: date) -> None:
    """Idempotent load of a time window: atomically replaces the days of [start, end_exclusive) only."""
    (
        df.repartition("trip_date")  # one file per day
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", window_filter(start, end_exclusive))
        .partitionBy("trip_date")
        .save(uri)
    )
