from datetime import date

from taxi_pipeline.lake import RAW_TRIPS_SCHEMA
from taxi_pipeline.transforms.silver import clean_trips

DAY = date(2023, 1, 2)


def raw_trip(**overrides) -> dict:
    """A valid raw row, as served by the API (strings only)."""
    row = {
        "trip_id": "t1", "taxi_id": "taxi1",
        "trip_start_timestamp": "2023-01-02T10:00:00.000", "trip_end_timestamp": "2023-01-02T10:15:00.000",
        "trip_seconds": "900", "trip_miles": "3.0",
        "pickup_census_tract": None, "dropoff_census_tract": None,
        "pickup_community_area": "76", "dropoff_community_area": "8",
        "fare": "20", "tips": "4", "tolls": "0", "extras": "1", "trip_total": "25",
        "payment_type": "Credit Card", "company": " Flash Cab ",
        "pickup_centroid_latitude": "41.98", "pickup_centroid_longitude": "-87.91",
        "pickup_centroid_location": "POINT (-87.91 41.98)",
        "dropoff_centroid_latitude": "41.89", "dropoff_centroid_longitude": "-87.63",
        "dropoff_centroid_location": "POINT (-87.63 41.89)",
    }  # fmt: skip
    return {**row, **overrides}


def clean(spark, rows):
    raw = spark.createDataFrame(rows, RAW_TRIPS_SCHEMA).selectExpr("*", f"date'{DAY}' AS trip_date")
    valid, rejected = clean_trips(raw)
    return valid.collect(), {r["trip_id"]: r["reject_reasons"] for r in rejected.collect()}


def test_valid_trip_is_typed_and_enriched(spark):
    valid, rejected = clean(spark, [raw_trip()])
    assert rejected == {}
    trip = valid[0]
    assert trip["trip_seconds"] == 900 and float(trip["trip_total"]) == 25.0
    assert trip["company"] == "Flash Cab"
    assert trip["trip_month"] == "2023-01" and trip["pickup_hour"] == 10
    assert trip["day_of_week"] == 1  # 2023-01-02 is a Monday
    assert trip["duration_min"] == 15.0 and trip["avg_speed_mph"] == 12.0
    assert trip["tip_pct"] == 20.0 and trip["is_airport_pickup"] is True


def test_legitimate_source_quirks_are_kept(spark):
    rows = [
        raw_trip(trip_id="outside_chicago", pickup_community_area=None, dropoff_community_area=None),
        raw_trip(trip_id="zero_miles", trip_miles="0"),
        raw_trip(trip_id="total_not_itemised", trip_total="27.5"),
        raw_trip(trip_id="cash", payment_type="Cash", company=None),
    ]
    valid, rejected = clean(spark, rows)
    assert rejected == {}
    by_id = {t["trip_id"]: t for t in valid}
    assert by_id["cash"]["tip_pct"] is None and by_id["cash"]["company"] == "Unknown"
    assert by_id["outside_chicago"]["is_airport_pickup"] is False


def test_invalid_trips_are_rejected_with_reasons(spark):
    rows = [
        raw_trip(trip_id="ok"),
        raw_trip(trip_id="no_total", fare=None, tips=None, tolls=None, extras=None, trip_total=None),
        raw_trip(trip_id="no_seconds", trip_seconds=None),
        raw_trip(trip_id="too_long", trip_seconds="90000"),
        raw_trip(trip_id="too_far", trip_miles="900"),
        raw_trip(trip_id="negative", fare="-5"),
        raw_trip(trip_id="too_expensive", trip_total="5000"),
        raw_trip(trip_id="backwards", trip_end_timestamp="2023-01-02T09:00:00.000"),
        raw_trip(trip_id="wrong_day", trip_start_timestamp="2023-01-03T10:00:00.000",
                 trip_end_timestamp="2023-01-03T10:15:00.000"),
        raw_trip(trip_id="bad_timestamp", trip_start_timestamp="not a date"),
    ]  # fmt: skip
    valid, rejected = clean(spark, rows)
    assert [t["trip_id"] for t in valid] == ["ok"]
    assert rejected == {
        "no_total": ["missing_trip_total"],
        "no_seconds": ["missing_trip_seconds"],
        "too_long": ["invalid_trip_seconds"],
        "too_far": ["invalid_trip_miles"],
        "negative": ["negative_amount"],
        "too_expensive": ["excessive_trip_total"],
        "backwards": ["end_before_start"],
        "wrong_day": ["start_outside_partition"],
        "bad_timestamp": ["missing_start_timestamp"],
    }


def test_duplicates_keep_one_row_and_no_row_is_lost(spark):
    rows = [raw_trip(trip_id="dup"), raw_trip(trip_id="dup"), raw_trip(trip_id="other")]
    valid, rejected = clean(spark, rows)
    assert sorted(t["trip_id"] for t in valid) == ["dup", "other"]
    assert rejected == {"dup": ["duplicate_trip_id"]}
    assert len(valid) + len(rejected) == len(rows)
