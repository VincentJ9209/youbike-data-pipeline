"""Official Taipei and New Taipei YouBike source adapters."""

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from youbike_pipeline.models import StationSnapshot


TAIPEI_API_URL = "https://tcgbusfs.blob.core.windows.net/dotapp/youbike/v2/youbike_immediate.json"
NEW_TAIPEI_API_URL = "https://data.ntpc.gov.tw/api/datasets/010e5b15-3823-4b20-b401-b1cf000550c5/json"
TAIPEI_TIMEZONE = ZoneInfo("Asia/Taipei")


def fetch_taipei(client: httpx.Client) -> list[StationSnapshot]:
    """Fetch and normalize the current Taipei station response."""
    response = client.get(TAIPEI_API_URL)
    response.raise_for_status()
    return parse_taipei(response.json(), captured_at=datetime.now(UTC))


def fetch_new_taipei(client: httpx.Client) -> list[StationSnapshot]:
    """Fetch and normalize the current New Taipei station response."""
    response = client.get(NEW_TAIPEI_API_URL)
    response.raise_for_status()
    return parse_new_taipei(response.json(), captured_at=datetime.now(UTC))


def parse_taipei(payload: object, *, captured_at: datetime) -> list[StationSnapshot]:
    """Normalize the Taipei flat JSON array into the shared contract."""
    return [
        StationSnapshot(
            source_city="taipei",
            station_id=_required_text(row, "sno"),
            station_name=_required_text(row, "sna"),
            district=_required_text(row, "sarea"),
            address=_optional_text(row.get("ar")),
            capacity=_integer(row, "quantity"),
            available_bikes=_integer(row, "available_rent_bikes"),
            available_docks=_integer(row, "available_return_bikes"),
            latitude=_float(row, "latitude"),
            longitude=_float(row, "longitude"),
            active=_is_active(row.get("act")),
            source_updated_at=_parse_taipei_time(_required_text(row, "srcUpdateTime")),
            captured_at=captured_at,
        )
        for row in _rows(payload)
    ]


def parse_new_taipei(payload: object, *, captured_at: datetime) -> list[StationSnapshot]:
    """Normalize the New Taipei flat JSON array into the shared contract."""
    return [
        StationSnapshot(
            source_city="new_taipei",
            station_id=_required_text(row, "sno"),
            station_name=_required_text(row, "sna"),
            district=_required_text(row, "sarea"),
            address=_optional_text(row.get("ar")),
            capacity=_integer(row, "tot_quantity"),
            available_bikes=_integer(row, "sbi_quantity"),
            available_docks=_integer(row, "bemp"),
            latitude=_float(row, "lat"),
            longitude=_float(row, "lng"),
            active=_is_active(row.get("act")),
            source_updated_at=_parse_taipei_time(_required_text(row, "mday")),
            captured_at=captured_at,
        )
        for row in _rows(payload)
    ]


def _rows(payload: object) -> list[Mapping[str, Any]]:
    if not isinstance(payload, list) or not all(isinstance(row, Mapping) for row in payload):
        raise ValueError("official YouBike payload must be a JSON array of station objects")
    return payload


def _required_text(row: Mapping[str, Any], field_name: str) -> str:
    value = _optional_text(row.get(field_name))
    if value is None:
        raise ValueError(f"{field_name} is required")
    return value


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


def _integer(row: Mapping[str, Any], field_name: str) -> int:
    try:
        return int(row[field_name])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"{field_name} must be an integer") from error


def _float(row: Mapping[str, Any], field_name: str) -> float:
    try:
        return float(row[field_name])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"{field_name} must be numeric") from error


def _is_active(value: Any) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes"}


def _parse_taipei_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=TAIPEI_TIMEZONE) if parsed.tzinfo is None else parsed
