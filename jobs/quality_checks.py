"""Spark job: data-quality gate for a layer. Exits non-zero when a blocking check fails.

  spark-submit jobs/quality_checks.py --layer silver --start 2023-01-01 --end 2023-02-01
  spark-submit jobs/quality_checks.py --layer gold
"""
from __future__ import annotations

import argparse
from datetime import date

from taxi_pipeline import quality
from taxi_pipeline.config import load_settings
from taxi_pipeline.spark import get_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", required=True, choices=["silver", "gold"])
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    args = parser.parse_args()

    settings = load_settings()
    spark = get_spark(f"quality_checks_{args.layer}")
    if args.layer == "silver":
        results = quality.silver_checks(spark, settings, args.start, args.end)
    else:
        results = quality.gold_checks(spark, settings)
    try:
        quality.publish_and_enforce(spark, settings, results)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
