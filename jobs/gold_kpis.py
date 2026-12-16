"""Spark job: silver -> gold. Recomputes the BI tables from the whole silver layer (small tables)."""
from __future__ import annotations

from taxi_pipeline.config import load_settings
from taxi_pipeline.lake import overwrite_delta, read_delta
from taxi_pipeline.spark import get_spark
from taxi_pipeline.transforms import gold


def main() -> None:
    settings = load_settings()
    spark = get_spark("gold_kpis")

    trips = read_delta(spark, settings.silver_trips_uri).cache()
    areas = read_delta(spark, settings.silver_community_areas_uri)
    tables = {
        "daily_kpis": gold.daily_kpis(trips),
        "pickup_zone_kpis": gold.pickup_zone_kpis(trips, areas),
        "hourly_demand": gold.hourly_demand(trips),
        "payment_type_kpis": gold.payment_type_kpis(trips),
    }
    for name, df in tables.items():
        overwrite_delta(df, settings.gold_uri(name))
    spark.stop()


if __name__ == "__main__":
    main()
