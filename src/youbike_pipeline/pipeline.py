"""Composable ingestion entry point shared by the command line and Airflow."""

import httpx

from youbike_pipeline.database import bootstrap_database, connect_database, load_snapshots
from youbike_pipeline.sources import fetch_new_taipei, fetch_taipei


def run_ingestion(database_url: str) -> dict[str, int]:
    """Fetch both city feeds and persist new snapshot identities."""
    with httpx.Client(timeout=30.0) as client:
        taipei_snapshots = fetch_taipei(client)
        new_taipei_snapshots = fetch_new_taipei(client)

    with connect_database(database_url) as conn:
        bootstrap_database(conn)
        taipei_inserted = load_snapshots(conn, taipei_snapshots)
        new_taipei_inserted = load_snapshots(conn, new_taipei_snapshots)

    return {
        "taipei_parsed": len(taipei_snapshots),
        "taipei_inserted": taipei_inserted,
        "new_taipei_parsed": len(new_taipei_snapshots),
        "new_taipei_inserted": new_taipei_inserted,
    }
