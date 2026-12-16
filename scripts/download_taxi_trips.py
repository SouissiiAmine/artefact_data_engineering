#!/usr/bin/env python3
"""Download a verified slice of Chicago Taxi Trips to a local folder (optional snapshot).

The pipeline itself downloads from the API in its bronze task. This script only builds a local
copy that the bronze task will prefer when it is present, which makes reruns fast and
independent from the availability of the API. Verified days are skipped on rerun.

Output:
  <out>/trip_date=YYYY-MM-DD/trips.csv
  <out>/trip_date=YYYY-MM-DD/_manifest.json
  <out>/_manifest_<start>_<end>.json   (summary of the whole period)

Usage:
  python3 scripts/download_taxi_trips.py --start 2023-01-01 --end 2023-04-01
  SODA_APP_TOKEN=... python3 scripts/download_taxi_trips.py ...   # optional, fewer throttles
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from taxi_pipeline.ingestion import soda  # noqa: E402

log = logging.getLogger("download_taxi_trips")


def download_day(day: date, out: Path, settings: soda.SodaSettings) -> dict:
    if done := soda.load_local_day(day, out):
        log.info("%s already verified (%d rows), skipping", day, done.manifest["row_count"])
        return done.manifest
    extract = soda.download_day_verified(day, settings)
    soda.save_local_day(day, extract, out)
    log.info("%s OK %d rows", day, extract.manifest["row_count"])
    return extract.manifest


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", required=True, type=date.fromisoformat, help="first day, inclusive (YYYY-MM-DD)")
    p.add_argument("--end", required=True, type=date.fromisoformat, help="last day, exclusive (YYYY-MM-DD)")
    p.add_argument("--out", default="data/raw/taxi_trips", type=Path)
    p.add_argument("--workers", default=6, type=int, help="days downloaded in parallel")
    p.add_argument("--page-size", default=50_000, type=int)
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )

    settings = soda.SodaSettings(page_size=args.page_size, app_token=os.environ.get("SODA_APP_TOKEN") or None)
    days = [args.start + timedelta(days=i) for i in range((args.end - args.start).days)]
    log.info("Downloading %d days [%s, %s) into %s", len(days), args.start, args.end, args.out)

    results: dict[date, dict] = {}
    failed: dict[date, str] = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(download_day, d, args.out, settings): d for d in days}
        for fut in as_completed(futures):
            d = futures[fut]
            try:
                results[d] = fut.result()
            except Exception as e:  # noqa: BLE001 - report every failed day at the end
                failed[d] = str(e)
                log.error("%s FAILED: %s", d, e)

    summary = {
        "dataset": "wrvz-psew (Taxi Trips 2013-2023)",
        "start": args.start.isoformat(),
        "end_exclusive": args.end.isoformat(),
        "days_expected": len(days),
        "days_verified": len(results),
        "total_rows": sum(m["row_count"] for m in results.values()),
        "failed_days": {d.isoformat(): msg for d, msg in sorted(failed.items())},
        "per_day": {d.isoformat(): results[d]["row_count"] for d in sorted(results)},
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / f"_manifest_{args.start}_{args.end}.json").write_text(json.dumps(summary, indent=2))
    log.info(
        "Verified %d/%d days, %d rows. Failed: %s",
        len(results), len(days), summary["total_rows"], sorted(map(str, failed)) or "none",
    )  # fmt: skip
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
