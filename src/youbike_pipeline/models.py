"""Domain contracts shared by source adapters and persistence code."""

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class StationSnapshot:
    """A normalized point-in-time station availability record."""

    source_city: str
    station_id: str
    station_name: str
    district: str
    address: str | None
    capacity: int
    available_bikes: int
    available_docks: int
    latitude: float
    longitude: float
    active: bool
    source_updated_at: datetime
    captured_at: datetime

    def __post_init__(self) -> None:
        if self.source_city not in {"taipei", "new_taipei"}:
            raise ValueError("source_city must be taipei or new_taipei")
        for field_name in ("station_id", "station_name", "district"):
            if not getattr(self, field_name).strip():
                raise ValueError(f"{field_name} is required")
        for field_name in ("capacity", "available_bikes", "available_docks"):
            if getattr(self, field_name) < 0:
                raise ValueError(f"{field_name} must be non-negative")
        if self.available_bikes > self.capacity:
            raise ValueError("available_bikes cannot exceed capacity")
        if self.available_docks > self.capacity:
            raise ValueError("available_docks cannot exceed capacity")
        if self.available_bikes + self.available_docks > self.capacity:
            raise ValueError("available bikes and docks cannot exceed capacity")
        for field_name in ("source_updated_at", "captured_at"):
            timestamp = getattr(self, field_name)
            if timestamp.tzinfo is None or timestamp.utcoffset() is None:
                raise ValueError(f"{field_name} must be timezone-aware")
