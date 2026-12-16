"""S3 (MinIO) helpers for the non-Spark parts of the pipeline."""
from __future__ import annotations

import json
import logging
import time

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from taxi_pipeline.config import Settings, load_settings

log = logging.getLogger(__name__)


def s3_client(settings: Settings):
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.aws_access_key_id,
        aws_secret_access_key=settings.aws_secret_access_key,
        region_name=settings.aws_region,
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5, "mode": "standard"}),
    )


def read_json(s3, bucket: str, key: str) -> dict | None:
    """The JSON object at s3://bucket/key, or None when it does not exist."""
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise


def object_size(s3, bucket: str, key: str) -> int | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404", "NotFound"):
            return None
        raise


def ensure_buckets(settings: Settings, attempts: int = 30, wait_seconds: float = 2.0) -> None:
    """Create the medallion buckets, waiting for the object store to be reachable."""
    s3 = s3_client(settings)
    buckets = [settings.bronze_bucket, settings.silver_bucket, settings.gold_bucket]
    for attempt in range(1, attempts + 1):
        try:
            existing = {b["Name"] for b in s3.list_buckets()["Buckets"]}
            for bucket in buckets:
                if bucket not in existing:
                    s3.create_bucket(Bucket=bucket)
                    log.info("Created bucket %s", bucket)
            return
        except (BotoCoreError, ClientError) as e:
            log.info("Object store not ready (attempt %d/%d): %s", attempt, attempts, e)
            time.sleep(wait_seconds)
    raise RuntimeError(f"Object store unreachable at {settings.s3_endpoint_url}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ensure_buckets(load_settings())
