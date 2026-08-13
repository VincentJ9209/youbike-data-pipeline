import json
from datetime import UTC, datetime
from pathlib import Path

import httpx

from youbike_pipeline.sources import fetch_new_taipei, fetch_taipei, parse_new_taipei, parse_taipei


SAMPLE_DIR = Path(__file__).parents[1] / "data" / "sample"
CAPTURED_AT = datetime(2026, 8, 13, 1, 5, tzinfo=UTC)


def test_parse_taipei_normalizes_official_fixture() -> None:
    payload = json.loads((SAMPLE_DIR / "taipei_sample.json").read_text(encoding="utf-8"))

    snapshots = parse_taipei(payload, captured_at=CAPTURED_AT)

    assert [(item.source_city, item.station_id) for item in snapshots] == [
        ("taipei", "500101001"),
        ("taipei", "500101002"),
    ]
    assert snapshots[0].capacity == 20
    assert snapshots[0].available_bikes == 8
    assert snapshots[0].available_docks == 12
    assert snapshots[0].source_updated_at.utcoffset().total_seconds() == 8 * 60 * 60


def test_parse_new_taipei_normalizes_official_fixture() -> None:
    payload = json.loads((SAMPLE_DIR / "new_taipei_sample.json").read_text(encoding="utf-8"))

    snapshots = parse_new_taipei(payload, captured_at=CAPTURED_AT)

    assert [(item.source_city, item.station_id) for item in snapshots] == [
        ("new_taipei", "500201001"),
        ("new_taipei", "500201002"),
    ]
    assert snapshots[0].district == "板橋區"
    assert snapshots[0].capacity == 30
    assert snapshots[0].available_bikes + snapshots[0].available_docks == 30


def test_fetch_taipei_uses_the_official_endpoint_and_normalizes_response() -> None:
    payload = json.loads((SAMPLE_DIR / "taipei_sample.json").read_text(encoding="utf-8"))
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        return httpx.Response(200, json=payload)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        snapshots = fetch_taipei(client)

    assert requested_urls == [
        "https://tcgbusfs.blob.core.windows.net/dotapp/youbike/v2/youbike_immediate.json"
    ]
    assert len(snapshots) == 2


def test_fetch_new_taipei_uses_the_official_endpoint_and_normalizes_response() -> None:
    payload = json.loads((SAMPLE_DIR / "new_taipei_sample.json").read_text(encoding="utf-8"))
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        return httpx.Response(200, json=payload)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        snapshots = fetch_new_taipei(client)

    assert requested_urls == [
        "https://data.ntpc.gov.tw/api/datasets/010e5b15-3823-4b20-b401-b1cf000550c5/json"
    ]
    assert len(snapshots) == 2
