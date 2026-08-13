# YouBike Data Pipeline

A reproducible local ELT pipeline for official YouBike station snapshots. Python ingestion normalizes Taipei and New Taipei data into PostgreSQL, dbt builds analytical models and quality checks, and Airflow orchestrates the end-to-end workflow.

## Architecture

```mermaid
flowchart LR
    T["Taipei YouBike API"] --> I["Python adapters"]
    N["New Taipei YouBike API"] --> I
    I --> R["PostgreSQL raw.youbike_station_snapshots"]
    R --> D["dbt staging and marts"]
    D --> Q["dbt schema and singular tests"]
    A["Airflow 3 DAG"] --> I
    A --> D
    A --> Q
    C["pytest and GitHub Actions"] --> I
    C --> D
    C --> A
```

## Scope and data contract

- Official sources: [Taipei YouBike 2.0 real-time information](https://data.taipei/dataset/detail?id=c6bc8aed-557d-41d5-bfb1-8da24f78f2fb) and [New Taipei YouBike 2.0 real-time information](https://data.ntpc.gov.tw/datasets/010E5B15-3823-4B20-B401-B1CF000550C5).
- Each source has an adapter that produces the same `StationSnapshot` contract. The Taipei adapter uses the live official `Quantity` capacity field; the New Taipei adapter uses `tot_quantity`.
- Raw snapshots are stored in `raw.youbike_station_snapshots`. The primary key is `(source_city, station_id, source_updated_at)`, so reloading an identical source snapshot adds no duplicates.
- dbt supplies `stg_youbike_snapshots`, `dim_station`, `fct_station_availability`, and `mart_district_availability`. Quality checks cover not-null, unique, accepted values, non-negative values, and capacity bounds.

## Airflow DAG

`youbike_pipeline` runs every 10 minutes with catchup disabled and two retries. Its task order is fixed:

```text
extract_and_load → dbt_run → dbt_test
```

On a fresh Docker Compose PostgreSQL volume, one manual run completed with all three tasks in `success`. The DAG uses the Airflow 3.3.0 `airflow.sdk` API while keeping ingestion logic independently testable in the Python package.

## Run locally with Docker

Requirements: Docker Desktop and Docker Compose.

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
docker compose exec airflow airflow dags unpause youbike_pipeline
docker compose exec airflow airflow dags trigger --run-id manual__local_demo youbike_pipeline
docker compose exec airflow airflow tasks states-for-dag-run youbike_pipeline manual__local_demo
```

The Airflow UI is available at `http://localhost:8080`. `airflow standalone` generates a local administrator account on its first start; use `docker compose logs airflow` for that start's credentials. `.env` is local-only and excluded from Git.

## Run tests and dbt without Docker

Prepare a reachable PostgreSQL 16 instance, then set `DATABASE_URL` and the `DBT_*` environment variables. This PowerShell example uses deterministic fixtures rather than the live API.

```powershell
uv sync --python 3.12 --dev
$env:DATABASE_URL = "postgresql://youbike:your_password@localhost:5432/youbike"
$env:DBT_HOST = "localhost"
$env:DBT_PORT = "5432"
$env:DBT_USER = "youbike"
$env:DBT_PASSWORD = "your_password"
$env:DBT_DATABASE = "youbike"
$env:DBT_SCHEMA = "public"
uv run pytest -q
uv run python scripts/load_sample_data.py
Copy-Item dbt/profiles.example.yml dbt/profiles.yml
uv run dbt build --project-dir dbt --profiles-dir dbt
```

To check freshness of recently loaded live snapshots, run:

```powershell
uv run dbt source freshness --project-dir dbt --profiles-dir dbt
```

Freshness is deliberately excluded from CI so that CI does not depend on external API latency or availability.

## CI

`.github/workflows/ci.yml` runs on `push` and `pull_request` and performs the following checks:

- Synchronizes locked Python 3.12 dependencies.
- Starts a PostgreSQL 16 service and runs the full pytest suite, including the database idempotency test.
- Loads local sample fixtures, then runs `dbt debug` and `dbt build`.
- Builds the Airflow production image and validates DAG import.

The workflow does not call a live YouBike API and requires no secrets.

## Docker Hub image

The verified public Airflow image is available at [vincent930/youbike-data-pipeline-airflow](https://hub.docker.com/r/vincent930/youbike-data-pipeline-airflow).

```powershell
docker pull vincent930/youbike-data-pipeline-airflow:latest
```

The image is built exclusively from `Dockerfile.airflow` after the CI `test` job succeeds on pushes to `master`.

## Repository layout

```text
src/youbike_pipeline/     # API adapters, contract, ingestion, PostgreSQL loader
sql/bootstrap.sql         # raw schema and idempotent target table
dbt/                      # staging/marts models and quality tests
airflow/dags/             # Airflow 3 orchestration DAG
tests/                    # unit, adapter, DB integration, DAG structure tests
data/sample/              # deterministic API fixtures
scripts/load_sample_data.py
Dockerfile.airflow
docker-compose.yml
```

## Verified boundaries

This is a reproducible local portfolio pipeline, not a production deployment. CI and dbt fixture validation are offline. Availability, volume, and published fields of the live APIs remain controlled by their providers.
