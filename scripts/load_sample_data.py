"""Load the tracked deterministic fixtures into a PostgreSQL database."""

import json
import os
from datetime import UTC, datetime
from pathlib import Path

from youbike_pipeline.database import bootstrap_database, connect_database, load_snapshots
from youbike_pipeline.sources import parse_new_taipei, parse_taipei


def main() -> None:
    database_url = os.environ["DATABASE_URL"]
    sample_dir = Path(__file__).parents[1] / "data" / "sample"
    captured_at = datetime(2026, 8, 13, 1, 5, tzinfo=UTC)
    taipei_payload = json.loads((sample_dir / "taipei_sample.json").read_text(encoding="utf-8"))
    new_taipei_payload = json.loads(
        (sample_dir / "new_taipei_sample.json").read_text(encoding="utf-8")
    )
    snapshots = parse_taipei(taipei_payload, captured_at=captured_at) + parse_new_taipei(
        new_taipei_payload, captured_at=captured_at
    )

    with connect_database(database_url) as conn:
        bootstrap_database(conn)
        inserted = load_snapshots(conn, snapshots)

    print(f"fixture_rows={len(snapshots)} inserted_rows={inserted}")


if __name__ == "__main__":
    main()
