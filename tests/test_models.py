from datetime import UTC, datetime

import pytest

from youbike_pipeline.models import StationSnapshot


def test_station_snapshot_preserves_a_timezone_aware_timestamp() -> None:
    snapshot = StationSnapshot(
        source_city="taipei",
        station_id="500101001",
        station_name="Test station",
        district="大安區",
        address=None,
        capacity=20,
        available_bikes=8,
        available_docks=12,
        latitude=25.0,
        longitude=121.0,
        active=True,
        source_updated_at=datetime(2026, 8, 13, 1, tzinfo=UTC),
        captured_at=datetime(2026, 8, 13, 1, 1, tzinfo=UTC),
    )

    assert snapshot.source_city == "taipei"
    assert snapshot.source_updated_at.tzinfo is not None


def test_station_snapshot_rejects_bikes_above_capacity() -> None:
    with pytest.raises(ValueError, match="available_bikes"):
        StationSnapshot(
            source_city="taipei",
            station_id="500101001",
            station_name="Test station",
            district="大安區",
            address=None,
            capacity=10,
            available_bikes=11,
            available_docks=0,
            latitude=25.0,
            longitude=121.0,
            active=True,
            source_updated_at=datetime(2026, 8, 13, 1, tzinfo=UTC),
            captured_at=datetime(2026, 8, 13, 1, 1, tzinfo=UTC),
        )
