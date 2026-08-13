"""PostgreSQL schema bootstrap and idempotent raw snapshot persistence."""

from collections.abc import Sequence
import os
from pathlib import Path

import psycopg

from youbike_pipeline.models import StationSnapshot


INSERT_SNAPSHOT_SQL = """
INSERT INTO raw_youbike_snapshot (
    source_city, station_id, station_name, district, address, capacity,
    available_bikes, available_docks, latitude, longitude, active,
    source_updated_at, captured_at
) VALUES (
    %(source_city)s, %(station_id)s, %(station_name)s, %(district)s, %(address)s,
    %(capacity)s, %(available_bikes)s, %(available_docks)s, %(latitude)s,
    %(longitude)s, %(active)s, %(source_updated_at)s, %(captured_at)s
)
ON CONFLICT (source_city, station_id, source_updated_at) DO NOTHING
"""


def connect_database(database_url: str) -> psycopg.Connection:
    """Open a PostgreSQL connection for the pipeline."""
    return psycopg.connect(database_url)


def bootstrap_database(conn: psycopg.Connection) -> None:
    """Create the raw snapshot table when it is absent."""
    default_schema_path = Path(__file__).parents[2] / "sql" / "bootstrap.sql"
    schema_path = Path(os.getenv("YOUBIKE_BOOTSTRAP_SQL_PATH", default_schema_path))
    schema_sql = schema_path.read_text(encoding="utf-8")
    with conn.cursor() as cursor:
        cursor.execute(schema_sql)
    conn.commit()


def load_snapshots(conn: psycopg.Connection, snapshots: Sequence[StationSnapshot]) -> int:
    """Insert only source records not already stored by the idempotency key."""
    inserted_rows = 0
    with conn.cursor() as cursor:
        for snapshot in snapshots:
            cursor.execute(INSERT_SNAPSHOT_SQL, _snapshot_parameters(snapshot))
            inserted_rows += cursor.rowcount
    conn.commit()
    return inserted_rows


def _snapshot_parameters(snapshot: StationSnapshot) -> dict[str, object]:
    return {
        "source_city": snapshot.source_city,
        "station_id": snapshot.station_id,
        "station_name": snapshot.station_name,
        "district": snapshot.district,
        "address": snapshot.address,
        "capacity": snapshot.capacity,
        "available_bikes": snapshot.available_bikes,
        "available_docks": snapshot.available_docks,
        "latitude": snapshot.latitude,
        "longitude": snapshot.longitude,
        "active": snapshot.active,
        "source_updated_at": snapshot.source_updated_at,
        "captured_at": snapshot.captured_at,
    }
