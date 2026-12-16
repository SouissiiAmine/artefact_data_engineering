"""Bronze layer: land verified raw CSV files, unmodified, in the object store.

Layout: s3://bronze/taxi_trips/trip_date=YYYY-MM-DD/trips.csv (+ _manifest.json)

For each day the source is, in order:
  1. the bronze bucket itself when the day is already there and intact (idempotent reruns),
  2. a verified local snapshot (scripts/download_taxi_trips.py), when mounted,
  3. the SODA API.
"""
from __future__ import annotations

import json
import logging
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

from taxi_pipeline.config import Settings, days_between
from taxi_pipeline.ingestion import soda
from taxi_pipeline.storage import object_size, read_json, s3_client

log = logging.getLogger(__name__)


def _keys(settings: Settings, day: date) -> tuple[str, str]:
    base = f"{settings.bronze_trips_prefix}/{soda.partition_name(day)}"
    return f"{base}/{soda.DATA_FILE}", f"{base}/{soda.MANIFEST_FILE}"


def _landed_manifest(s3, settings: Settings, day: date) -> dict | None:
    """The manifest of a day already in bronze, if the data file is there with the expected size."""
    data_key, manifest_key = _keys(settings, day)
    manifest = read_json(s3, settings.bronze_bucket, manifest_key)
    if manifest and manifest.get("verified") and object_size(s3, settings.bronze_bucket, data_key) == manifest["bytes"]:
        return manifest
    return None


def ingest_day(day: date, settings: Settings, s3=None) -> dict:
    s3 = s3 or s3_client(settings)
    if manifest := _landed_manifest(s3, settings, day):
        log.info("%s already in bronze (%d rows)", day, manifest["row_count"])
        return {**manifest, "ingested_from": "bronze"}

    extract = soda.load_local_day(day, Path(settings.snapshot_dir))
    origin = "snapshot"
    if extract is None:
        extract = soda.download_day_verified(day, soda.SodaSettings(app_token=settings.soda_app_token))
        origin = "api"

    data_key, manifest_key = _keys(settings, day)
    s3.put_object(Bucket=settings.bronze_bucket, Key=data_key, Body=extract.data, ContentType="text/csv")
    # The manifest is written last: its presence marks the day as complete.
    s3.put_object(
        Bucket=settings.bronze_bucket,
        Key=manifest_key,
        Body=json.dumps(extract.manifest, indent=2).encode(),
        ContentType="application/json",
    )
    log.info("%s ingested from %s (%d rows)", day, origin, extract.manifest["row_count"])
    return {**extract.manifest, "ingested_from": origin}


def ingest_window(start: date, end_exclusive: date, settings: Settings) -> dict:
    """Ingest every day of [start, end_exclusive). Fails if any day cannot be verified."""
    days = days_between(start, end_exclusive)
    s3 = s3_client(settings)  # boto3 clients are thread-safe
    with ThreadPoolExecutor(max_workers=settings.ingest_workers) as pool:
        manifests = list(pool.map(lambda d: ingest_day(d, settings, s3), days))
    return {
        "start": start.isoformat(),
        "end_exclusive": end_exclusive.isoformat(),
        "days": len(manifests),
        "rows": sum(m["row_count"] for m in manifests),
        "ingested_from": dict(Counter(m["ingested_from"] for m in manifests)),
    }


def check_window(start: date, end_exclusive: date, settings: Settings) -> dict:
    """Quality gate: every day of the window is in bronze, complete with respect to the source."""
    s3 = s3_client(settings)
    problems: list[str] = []
    rows = 0
    for day in days_between(start, end_exclusive):
        manifest = _landed_manifest(s3, settings, day)
        if manifest is None:
            problems.append(f"{day}: missing or incomplete in bronze")
        elif manifest["row_count"] != manifest["source_count"]:
            problems.append(f"{day}: {manifest['row_count']} rows landed, source has {manifest['source_count']}")
        else:
            rows += manifest["row_count"]
    if problems:
        raise ValueError("Bronze check failed:\n" + "\n".join(problems))
    return {"days": (end_exclusive - start).days, "rows": rows}
