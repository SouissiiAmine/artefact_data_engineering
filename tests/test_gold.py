from datetime import date
from decimal import Decimal

from taxi_pipeline.transforms import gold

SCHEMA = (
    "trip_id string, taxi_id string, trip_date date, trip_month string, day_of_week int, pickup_hour int, "
    "trip_seconds int, duration_min double, trip_miles double, pickup_community_area int, payment_type string, "
    "fare decimal(10,2), tips decimal(10,2), tolls decimal(10,2), extras decimal(10,2), trip_total decimal(10,2), "
    "tip_pct double"
)


def trip(trip_id, day, area, total, seconds=600, payment="Credit Card", taxi="a", hour=8, tip_pct=None):
    money = Decimal(str(total))
    return (trip_id, taxi, day, f"{day:%Y-%m}", day.isoweekday(), hour, seconds, seconds / 60, 2.0, area, payment,
            money, Decimal("0"), Decimal("0"), Decimal("0"), money, tip_pct)  # fmt: skip


def trips_df(spark):
    d1, d2 = date(2023, 1, 2), date(2023, 1, 3)
    return spark.createDataFrame(
        [
            trip("1", d1, 8, 10, seconds=600, tip_pct=20.0),
            trip("2", d1, 8, 30, seconds=1200, taxi="b", tip_pct=10.0),
            trip("3", d1, 76, 50, seconds=0, payment="Cash"),
            trip("4", d2, None, 20, seconds=300, payment="Cash"),
        ],
        SCHEMA,
    )


def test_daily_kpis(spark):
    rows = {r["trip_date"]: r for r in gold.daily_kpis(trips_df(spark)).collect()}
    day = rows[date(2023, 1, 2)]
    assert day["trips"] == 3 and day["active_taxis"] == 2
    assert day["total_revenue"] == Decimal("90.00") and day["avg_trip_total"] == 30.0
    assert day["avg_trip_duration_min"] == 15.0  # the 0-second trip is ignored
    assert rows[date(2023, 1, 3)]["trips"] == 1


def test_pickup_zone_kpis_ranks_zones_and_names_unknown(spark):
    areas = spark.createDataFrame([(8, "Near North Side"), (76, "Ohare")], "community_area int, community_name string")
    rows = gold.pickup_zone_kpis(trips_df(spark), areas).orderBy("trips_rank", "community_name").collect()
    assert [(r["community_name"], r["trips"], r["trips_rank"]) for r in rows] == [
        ("Near North Side", 2, 1),
        ("Ohare", 1, 2),
        (gold.UNKNOWN_ZONE, 1, 2),
    ]
    assert sum(r["trips"] for r in rows) == 4
    assert rows[0]["trips_share_pct"] == 50.0


def test_hourly_demand_and_payment_types(spark):
    trips = trips_df(spark)
    hourly = {(r["day_of_week"], r["pickup_hour"]): r for r in gold.hourly_demand(trips).collect()}
    assert hourly[(1, 8)]["trips"] == 3 and hourly[(1, 8)]["avg_trips_per_day"] == 3.0
    payments = {r["payment_type"]: r for r in gold.payment_type_kpis(trips).collect()}
    assert payments["Credit Card"]["avg_tip_pct"] == 15.0
    assert payments["Cash"]["avg_tip_pct"] is None and payments["Cash"]["total_revenue"] == Decimal("70.00")
