"""Verified extraction of Chicago Taxi Trips (dataset wrvz-psew) from the SODA API.

One day of data is fetched as raw CSV (paginated with $limit/$offset and a stable $order=:id)
and only accepted when:
  * the number of downloaded rows equals the source count(trip_id) for that day,
    counted before and after the download,
  * every trip_id is unique (no pagination drift),
  * every row has the expected 23 columns and a trip_start_timestamp inside the day.
The bytes are kept exactly as served. A day is retried with exponential backoff until it
passes, because the API returns frequent 503s and timeouts. Any missing value therefore
comes from the source, never from the download.

Standard library only, so the same code runs on a laptop and in an Airflow task.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import http.client
import io
import json
import logging
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BASE_URL = "https://data.cityofchicago.org/resource/wrvz-psew"
COLUMNS = [
    "trip_id", "taxi_id", "trip_start_timestamp", "trip_end_timestamp", "trip_seconds",
    "trip_miles", "pickup_census_tract", "dropoff_census_tract", "pickup_community_area",
    "dropoff_community_area", "fare", "tips", "tolls", "extras", "trip_total", "payment_type",
    "company", "pickup_centroid_latitude", "pickup_centroid_longitude", "pickup_centroid_location",
    "dropoff_centroid_latitude", "dropoff_centroid_longitude", "dropoff_centroid_location",
]  # fmt: skip
RETRYABLE_HTTP = {429, 500, 502, 503, 504}
DATA_FILE = "trips.csv"
MANIFEST_FILE = "_manifest.json"

log = logging.getLogger(__name__)


class IncompleteDayError(Exception):
    """Downloaded data does not match the source for a day; the day must be retried."""


@dataclass
class SodaSettings:
    page_size: int = 50_000
    timeout: int = 300
    max_attempts: int = 12
    max_backoff: int = 120
    day_attempts: int = 8
    app_token: str | None = None


@dataclass
class DayExtract:
    data: bytes  # CSV exactly as served, with a single header line
    manifest: dict


def partition_name(day: date) -> str:
    return f"trip_date={day.isoformat()}"


def http_get(url: str, params: dict[str, str], s: SodaSettings) -> bytes:
    """GET with retries on 429/5xx/timeouts. Returns the decompressed body."""
    full_url = f"{url}?{urllib.parse.urlencode(params)}"
    headers = {"Accept-Encoding": "gzip", "User-Agent": "taxi-pipeline/1.0"}
    if s.app_token:
        headers["X-App-Token"] = s.app_token
    for attempt in range(1, s.max_attempts + 1):
        try:
            req = urllib.request.Request(full_url, headers=headers)
            with urllib.request.urlopen(req, timeout=s.timeout) as resp:
                body = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                return body
        except urllib.error.HTTPError as e:
            if e.code not in RETRYABLE_HTTP:
                raise
            reason = f"HTTP {e.code}"
        # http.client.HTTPException covers a response cut mid-body (IncompleteRead).
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError, EOFError) as e:
            reason = type(e).__name__
        wait = min(s.max_backoff, 2**attempt) + random.uniform(0, 3)
        log.debug("%s (attempt %d/%d), retrying in %.0fs: %s", reason, attempt, s.max_attempts, wait, full_url)
        time.sleep(wait)
    raise IncompleteDayError(f"giving up after {s.max_attempts} attempts: {full_url}")


def day_filter(day: date) -> str:
    nxt = day + timedelta(days=1)
    return f"trip_start_timestamp >= '{day}T00:00:00' AND trip_start_timestamp < '{nxt}T00:00:00'"


def source_count(day: date, s: SodaSettings) -> int:
    body = http_get(f"{BASE_URL}.json", {"$select": "count(trip_id)", "$where": day_filter(day)}, s)
    return int(json.loads(body)[0]["count_trip_id"])


def fetch_day_rows(day: date, s: SodaSettings) -> tuple[list[list[str]], bytes]:
    """Parsed rows (for validation) and the raw CSV bytes as served (one header) for one day."""
    rows: list[list[str]] = []
    raw_pages: list[bytes] = []
    offset = 0
    while True:
        params = {
            "$select": ",".join(COLUMNS),
            "$where": day_filter(day),
            "$order": ":id",
            "$limit": str(s.page_size),
            "$offset": str(offset),
        }
        body = http_get(f"{BASE_URL}.csv", params, s)
        if not body.endswith(b"\n"):
            raise IncompleteDayError(f"{day}: truncated page at offset {offset}")
        reader = csv.reader(io.StringIO(body.decode("utf-8"), newline=""))
        header = next(reader, None)
        if header != COLUMNS:
            raise IncompleteDayError(f"{day}: unexpected header {header}")
        page = list(reader)
        rows.extend(page)
        # Keep the bytes exactly as served; the header line is kept from the first page only.
        raw_pages.append(body if not raw_pages else body.split(b"\n", 1)[1])
        if len(page) < s.page_size:
            return rows, b"".join(raw_pages)
        offset += s.page_size


def validate(day: date, rows: list[list[str]], expected: int) -> None:
    """Raise IncompleteDayError unless `rows` is a complete, consistent copy of the day."""
    if len(rows) != expected:
        raise IncompleteDayError(f"{day}: downloaded {len(rows)} rows, source has {expected}")
    bad_width = sum(1 for r in rows if len(r) != len(COLUMNS))
    if bad_width:
        raise IncompleteDayError(f"{day}: {bad_width} rows without {len(COLUMNS)} columns")
    unique_ids = len({r[0] for r in rows})
    if unique_ids != len(rows):
        raise IncompleteDayError(f"{day}: {len(rows) - unique_ids} duplicated trip_id (pagination drift)")
    prefix = day.isoformat()
    outside = sum(1 for r in rows if not r[2].startswith(prefix))
    if outside:
        raise IncompleteDayError(f"{day}: {outside} rows with trip_start_timestamp outside the day")


def build_manifest(day: date, data: bytes, row_count: int, expected: int) -> dict:
    return {
        "trip_date": day.isoformat(),
        "source": f"{BASE_URL}.csv",
        "where": day_filter(day),
        "source_count": expected,
        "row_count": row_count,
        "sha256": hashlib.sha256(data).hexdigest(),
        "bytes": len(data),
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "verified": True,
    }


def download_day_verified(day: date, s: SodaSettings) -> DayExtract:
    """Download one day and return it only once it matches the source."""
    for attempt in range(1, s.day_attempts + 1):
        try:
            expected = source_count(day, s)
            rows, data = fetch_day_rows(day, s)
            validate(day, rows, expected)
            # The source is static (last updated 2024-02), but re-check the count to be sure.
            if (recount := source_count(day, s)) != expected:
                raise IncompleteDayError(f"{day}: source count changed {expected} -> {recount}")
            return DayExtract(data=data, manifest=build_manifest(day, data, len(rows), expected))
        except IncompleteDayError as e:
            log.warning("%s attempt %d/%d failed: %s", day, attempt, s.day_attempts, e)
            time.sleep(min(120, 10 * attempt))
    raise IncompleteDayError(f"{day}: could not download a verified copy")


def save_local_day(day: date, extract: DayExtract, out: Path) -> None:
    part_dir = out / partition_name(day)
    part_dir.mkdir(parents=True, exist_ok=True)
    tmp = part_dir / f"{DATA_FILE}.tmp"
    tmp.write_bytes(extract.data)
    tmp.replace(part_dir / DATA_FILE)
    # The manifest is written last: its presence marks the day as complete.
    (part_dir / MANIFEST_FILE).write_text(json.dumps(extract.manifest, indent=2))


def load_local_day(day: date, out: Path) -> DayExtract | None:
    """A previously verified local copy of the day, or None if absent or altered."""
    part_dir = out / partition_name(day)
    try:
        manifest = json.loads((part_dir / MANIFEST_FILE).read_text())
        data = (part_dir / DATA_FILE).read_bytes()
    except (OSError, json.JSONDecodeError):
        return None
    if manifest.get("verified") and hashlib.sha256(data).hexdigest() == manifest.get("sha256"):
        return DayExtract(data=data, manifest=manifest)
    return None
