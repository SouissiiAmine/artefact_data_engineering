"""Spark job: load reference data (Chicago community areas) into the silver layer."""
from __future__ import annotations

from taxi_pipeline.config import load_settings
from taxi_pipeline.lake import overwrite_delta
from taxi_pipeline.spark import get_spark


def main() -> None:
    settings = load_settings()
    spark = get_spark("reference_data")
    areas = (
        spark.read.option("header", True)
        .schema("community_area int, community_name string")
        .csv(f"file://{settings.seeds_dir}/community_areas.csv")
    )
    overwrite_delta(areas, settings.silver_community_areas_uri)
    spark.stop()


if __name__ == "__main__":
    main()
