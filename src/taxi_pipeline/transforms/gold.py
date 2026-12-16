"""Silver -> gold aggregations for the BI team. Pure functions (DataFrame in, DataFrame out), no I/O."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

UNKNOWN_ZONE = "Outside Chicago / unknown"


def _avg(col: str | Column, scale: int = 2) -> Column:
    return F.round(F.avg(col).cast("double"), scale)


def _timed_duration() -> Column:
    """Duration in minutes, ignoring trips reported with 0 seconds (about 2% of the source)."""
    return F.when(F.col("trip_seconds") > 0, F.col("duration_min"))


def daily_kpis(trips: DataFrame) -> DataFrame:
    """One row per day: volume, revenue and trip profile."""
    return trips.groupBy("trip_date").agg(
        F.count("*").alias("trips"),
        F.countDistinct("taxi_id").alias("active_taxis"),
        F.sum("trip_total").alias("total_revenue"),
        F.sum("fare").alias("fare_revenue"),
        F.sum("tips").alias("tips_revenue"),
        F.sum("tolls").alias("tolls_revenue"),
        F.sum("extras").alias("extras_revenue"),
        _avg("trip_total").alias("avg_trip_total"),
        _avg(_timed_duration()).alias("avg_trip_duration_min"),
        F.round(F.percentile_approx(_timed_duration(), 0.5), 2).alias("median_trip_duration_min"),
        _avg("trip_miles").alias("avg_trip_miles"),
    )


def pickup_zone_kpis(trips: DataFrame, community_areas: DataFrame) -> DataFrame:
    """One row per month and pickup community area, ranked by number of trips within the month."""
    month = Window.partitionBy("trip_month")
    by_zone = trips.groupBy("trip_month", "pickup_community_area").agg(
        F.count("*").alias("trips"),
        F.sum("trip_total").alias("total_revenue"),
        _avg("fare").alias("avg_fare"),
        _avg(_timed_duration()).alias("avg_trip_duration_min"),
    )
    names = community_areas.select(F.col("community_area").alias("pickup_community_area"), "community_name")
    return (
        by_zone.join(F.broadcast(names), "pickup_community_area", "left")
        .withColumn("community_name", F.coalesce("community_name", F.lit(UNKNOWN_ZONE)))
        .withColumn("trips_share_pct", F.round(F.col("trips") / F.sum("trips").over(month) * 100, 2))
        .withColumn("trips_rank", F.dense_rank().over(month.orderBy(F.desc("trips"))))
        .select(
            "trip_month", "trips_rank", "pickup_community_area", "community_name",
            "trips", "trips_share_pct", "total_revenue", "avg_fare", "avg_trip_duration_min",
        )  # fmt: skip
    )


def hourly_demand(trips: DataFrame) -> DataFrame:
    """Demand profile: one row per weekday (1 = Monday) and pickup hour."""
    return (
        trips.groupBy("day_of_week", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("trip_date").alias("days_observed"),
            _avg("trip_total").alias("avg_trip_total"),
        )
        .withColumn("avg_trips_per_day", F.round(F.col("trips") / F.col("days_observed"), 1))
    )


def payment_type_kpis(trips: DataFrame) -> DataFrame:
    """One row per month and payment type. Tip rate is only defined for electronic payments."""
    return trips.groupBy("trip_month", "payment_type").agg(
        F.count("*").alias("trips"),
        F.sum("trip_total").alias("total_revenue"),
        F.sum("tips").alias("tips_revenue"),
        _avg("tip_pct").alias("avg_tip_pct"),
    )
