import json
import os
from datetime import UTC, datetime
from pathlib import Path

import pytest

from youbike_pipeline.database import bootstrap_database, connect_database, load_snapshots
from youbike_pipeline.sources import parse_taipei


SAMPLE_DIR = Path(__file__).parents[1] / "data" / "sample"
CAPTURED_AT = datetime(2026, 8, 13, 1, 5, tzinfo=UTC)


@pytest.fixture
def database_url() -> str:
    value = os.getenv("DATABASE_URL")
    if value is None:
        pytest.skip("DATABASE_URL is required for PostgreSQL integration tests")
    return value


def test_load_snapshots_is_idempotent_for_source_identity(database_url: str) -> None:
    payload = json.loads((SAMPLE_DIR / "taipei_sample.json").read_text(encoding="utf-8"))
    snapshots = parse_taipei(payload, captured_at=CAPTURED_AT)

    with connect_database(database_url) as conn:
        bootstrap_database(conn)
        with conn.cursor() as cursor:
            cursor.execute("TRUNCATE raw_youbike_snapshot")
        conn.commit()

        assert load_snapshots(conn, snapshots) == 2
        assert load_snapshots(conn, snapshots) == 0

        with conn.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM raw_youbike_snapshot")
            assert cursor.fetchone()[0] == 2
