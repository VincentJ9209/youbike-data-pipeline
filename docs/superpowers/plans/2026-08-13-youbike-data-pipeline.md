# YouBike Data Pipeline Implementation Plan

> **For agentic workers:** Execute this plan with test-first changes and verify every task before committing.

**Goal:** Build a reproducible local YouBike ELT portfolio pipeline using Python, PostgreSQL, dbt, Airflow, Docker, pytest, and CI.

**Architecture:** Source adapters normalize the two official city payloads into one immutable contract. PostgreSQL stores idempotent raw snapshots, dbt produces clean relational models and quality gates, and one Airflow DAG runs ingestion followed by dbt build steps.

**Tech Stack:** Python 3.12, uv, httpx, psycopg, PostgreSQL 16, dbt-postgres 1.x, Apache Airflow 3.3.0, pytest, Docker Compose, GitHub Actions.

## Global Constraints

- Airflow runs only in Linux containers and remains fixed to version 3.3.0.
- CI loads deterministic fixtures and never requests either live API.
- The raw table identity is `(source_city, station_id, source_updated_at)`.
- Repository-facing prose and code are professional English.
- No optional platforms or frameworks are added before all core gates pass.

### Task 1: Source adapters and normalized contract

**Files:** `pyproject.toml`, `src/youbike_pipeline/models.py`, `src/youbike_pipeline/sources.py`, fixtures, `tests/test_models.py`, `tests/test_sources.py`.

- [ ] Write parser and validation tests that initially fail because the package does not exist.
- [ ] Create a frozen `StationSnapshot`, timezone-aware timestamp parsing, and one parser per official city schema.
- [ ] Run `uv run pytest tests/test_models.py tests/test_sources.py -q` and commit `feat: add normalized YouBike source adapters`.

### Task 2: PostgreSQL idempotent raw loading

**Files:** `sql/bootstrap.sql`, `src/youbike_pipeline/database.py`, `src/youbike_pipeline/pipeline.py`, `tests/test_database.py`.

- [ ] Write fixture-backed integration tests for schema creation and duplicate suppression.
- [ ] Add parameterized inserts with `ON CONFLICT DO NOTHING` and reusable ingestion evidence.
- [ ] Run database tests against PostgreSQL and commit `feat: add idempotent PostgreSQL snapshot loading`.

### Task 3: dbt transformations and data quality

**Files:** `dbt/dbt_project.yml`, profiles example, source configuration, staging/mart models, generic and singular tests.

- [ ] Load fixtures into PostgreSQL.
- [ ] Run `dbt debug` and `dbt build`; inspect model grain queries.
- [ ] Commit `feat: add dbt warehouse models and quality tests`.

### Task 4: Airflow orchestration

**Files:** `airflow/dags/youbike_pipeline.py`, `tests/test_airflow_dag.py`.

- [ ] Write a failing DAG import/structure test.
- [ ] Add the three-task chain `extract_and_load -> dbt_run -> dbt_test` with the specified schedule and retries.
- [ ] Parse and trigger it in the Linux Airflow image; commit `feat: orchestrate the YouBike ELT pipeline with Airflow`.

### Task 5: Docker reproducibility

**Files:** `Dockerfile.airflow`, `docker-compose.yml`.

- [ ] Add PostgreSQL 16 and a minimal Airflow 3.3.0 Python 3.12 service with health checks.
- [ ] Verify a clean Compose startup and manual DAG run.
- [ ] Commit `build: add reproducible Docker Compose environment`.

### Task 6: Deterministic CI and portfolio documentation

**Files:** `.github/workflows/ci.yml`, `README.md`.

- [ ] Create CI with PostgreSQL service, pytest, fixture load, dbt build, and DAG import validation.
- [ ] Document architecture, sources, evidence, quality gates, clean-run procedure, limits, and repository tree.
- [ ] Commit `ci: verify ingestion, dbt models, and DAG` and `docs: make the data pipeline portfolio-ready`.

### Final verification

- [ ] Re-run unit, database, dbt, DAG, Compose, and CI-equivalent checks against the final tree.
- [ ] Check tracked files and ignore rules for credentials and local runtime data.
- [ ] Match every item in the handoff acceptance checklist to fresh evidence.
