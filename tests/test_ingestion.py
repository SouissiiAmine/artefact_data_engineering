import http.client
from datetime import date

import pytest

from taxi_pipeline.config import clamp_window, load_settings
from taxi_pipeline.ingestion import soda

DAY = date(2023, 1, 2)


def row(trip_id: str, start: str = "2023-01-02T10:00:00.000") -> list[str]:
    values = [""] * len(soda.COLUMNS)
    values[0], values[2] = trip_id, start
    return values


def test_validate_accepts_a_complete_day():
    soda.validate(DAY, [row("a"), row("b")], expected=2)


@pytest.mark.parametrize(
    "rows, expected, message",
    [
        ([row("a")], 2, "source has 2"),
        ([row("a"), row("a")], 2, "duplicated trip_id"),
        ([row("a"), row("b")[:5]], 2, "columns"),
        ([row("a"), row("b", "2023-01-03T00:00:00.000")], 2, "outside the day"),
    ],
)
def test_validate_rejects_incomplete_or_inconsistent_days(rows, expected, message):
    with pytest.raises(soda.IncompleteDayError, match=message):
        soda.validate(DAY, rows, expected)


def test_local_snapshot_roundtrip_detects_alteration(tmp_path):
    data = b"trip_id\na\n"
    extract = soda.DayExtract(data=data, manifest=soda.build_manifest(DAY, data, 1, 1))
    soda.save_local_day(DAY, extract, tmp_path)
    assert soda.load_local_day(DAY, tmp_path).manifest["row_count"] == 1
    (tmp_path / soda.partition_name(DAY) / soda.DATA_FILE).write_bytes(b"trip_id\n")
    assert soda.load_local_day(DAY, tmp_path) is None


def test_day_filter_is_a_half_open_interval():
    assert soda.day_filter(date(2023, 1, 31)) == (
        "trip_start_timestamp >= '2023-01-31T00:00:00' AND trip_start_timestamp < '2023-02-01T00:00:00'"
    )


def test_clamp_window(monkeypatch):
    monkeypatch.setenv("PIPELINE_START_DATE", "2023-01-10")
    monkeypatch.setenv("PIPELINE_END_DATE", "2023-02-15")
    settings = load_settings()
    assert clamp_window(date(2023, 1, 1), date(2023, 2, 1), settings) == (date(2023, 1, 10), date(2023, 2, 1))
    assert clamp_window(date(2023, 2, 1), date(2023, 3, 1), settings) == (date(2023, 2, 1), date(2023, 2, 16))
    assert clamp_window(date(2023, 3, 1), date(2023, 4, 1), settings) is None


def test_http_get_retries_when_the_response_is_cut_mid_body(monkeypatch):
    class Response:
        headers = {}

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b"ok"

    calls = []

    def flaky_urlopen(request, timeout):
        calls.append(request.full_url)
        if len(calls) == 1:
            raise http.client.IncompleteRead(b"partial", 136)
        return Response()

    monkeypatch.setattr(soda.urllib.request, "urlopen", flaky_urlopen)
    monkeypatch.setattr(soda.time, "sleep", lambda seconds: None)
    assert soda.http_get("https://example.test/data.csv", {"$limit": "1"}, soda.SodaSettings()) == b"ok"
    assert len(calls) == 2
