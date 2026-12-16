"""Pipeline settings, read from environment variables (see .env.example and docker-compose.yml)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, timedelta

DATASET = "taxi_trips"


@dataclass(frozen=True)
class Settings:
    period_start: date  # inclusive
    period_end: date  # inclusive
    s3_endpoint_url: str
    aws_access_key_id: str
    aws_secret_access_key: str
    aws_region: str
    bronze_bucket: str
    silver_bucket: str
    gold_bucket: str
    snapshot_dir: str
    seeds_dir: str
    ingest_workers: int
    soda_app_token: str | None

    @property
    def period_end_exclusive(self) -> date:
        return self.period_end + timedelta(days=1)

    # Bronze: raw CSV files, one folder per day.
    @property
    def bronze_trips_prefix(self) -> str:
        return DATASET

    @property
    def bronze_trips_uri(self) -> str:
        return f"s3a://{self.bronze_bucket}/{DATASET}"

    # Silver: Delta tables.
    @property
    def silver_trips_uri(self) -> str:
        return f"s3a://{self.silver_bucket}/{DATASET}"

    @property
    def silver_rejected_uri(self) -> str:
        return f"s3a://{self.silver_bucket}/{DATASET}_rejected"

    @property
    def silver_community_areas_uri(self) -> str:
        return f"s3a://{self.silver_bucket}/community_areas"

    # Gold: Delta tables.
    def gold_uri(self, table: str) -> str:
        return f"s3a://{self.gold_bucket}/{table}"


def load_settings() -> Settings:
    env = os.environ
    return Settings(
        period_start=date.fromisoformat(env.get("PIPELINE_START_DATE", "2023-01-01")),
        period_end=date.fromisoformat(env.get("PIPELINE_END_DATE", "2023-03-31")),
        s3_endpoint_url=env.get("S3_ENDPOINT_URL", "http://minio:9000"),
        aws_access_key_id=env.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=env.get("AWS_SECRET_ACCESS_KEY", "minioadmin123"),
        aws_region=env.get("AWS_REGION", "us-east-1"),
        bronze_bucket=env.get("BRONZE_BUCKET", "bronze"),
        silver_bucket=env.get("SILVER_BUCKET", "silver"),
        gold_bucket=env.get("GOLD_BUCKET", "gold"),
        snapshot_dir=env.get("SNAPSHOT_DIR", "/opt/airflow/data/raw/taxi_trips"),
        seeds_dir=env.get("SEEDS_DIR", "/opt/airflow/seeds"),
        ingest_workers=int(env.get("INGEST_WORKERS", "6")),
        soda_app_token=env.get("SODA_APP_TOKEN") or None,
    )


def clamp_window(start: date, end_exclusive: date, settings: Settings) -> tuple[date, date] | None:
    """Intersect [start, end_exclusive) with the configured period. None when they do not overlap."""
    lo = max(start, settings.period_start)
    hi = min(end_exclusive, settings.period_end_exclusive)
    return (lo, hi) if lo < hi else None


def days_between(start: date, end_exclusive: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end_exclusive - start).days)]
