"""Spark job: bronze (raw CSV) -> silver (clean Delta tables) for one time window.

  spark-submit jobs/silver_trips.py --start 2023-01-01 --end 2023-02-01   (end is exclusive)
"""
from __future__ import annotations

import argparse
from datetime import date

from taxi_pipeline.config import load_settings
from taxi_pipeline.lake import overwrite_delta_window, read_bronze_trips
from taxi_pipeline.spark import get_spark
from taxi_pipeline.transforms.silver import clean_trips


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    settings = load_settings()
    spark = get_spark("silver_trips")

    raw = read_bronze_trips(spark, settings, args.start, args.end)
    valid, rejected = clean_trips(raw)
    overwrite_delta_window(valid, settings.silver_trips_uri, args.start, args.end)
    overwrite_delta_window(rejected, settings.silver_rejected_uri, args.start, args.end)
    spark.stop()


if __name__ == "__main__":
    main()
