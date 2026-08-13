# YouBike Data Pipeline — Codex Implementation Handoff

> **Execution mode:** New Codex conversation / isolated workspace.
> **Goal:** Build a 2–3 day portfolio-grade Data Engineering repo named `youbike-data-pipeline`.
> **Primary hiring signal:** Data ingestion → PostgreSQL → dbt modeling → data quality → Airflow orchestration → tests → Docker → CI.
> **Do not add AI/LLM features.**

## 0. Portfolio role

This repo complements the existing portfolio:

- `rag-knowledge-assistant`: RAG/LLM, retrieval evaluation, FastAPI, pytest, Docker, GitHub Actions.
- `FleetVision`: CV, data governance, annotation QA, human review, model evaluation.
- `youbike-data-pipeline`: **Data Engineering first** — ingestion, relational persistence, ELT modeling, orchestration, data quality and reproducibility.

The repository must read like a small professional engineering project, not a course exercise.

## 1. Global constraints

- Canonical repo/folder name: `youbike-data-pipeline`
- Time box: 2–3 days.
- Python: **3.12**
- Apache Airflow: **3.3.0**
- PostgreSQL: **16**
- dbt: Python dbt Core v1 generation; use `dbt-postgres>=1.10,<2.0` and lock the resolved version. Do not use dbt Core v2 alpha/Fusion in this sprint.
- Dependency management: prefer `uv`.
- Testing: `pytest`.
- Run Airflow in Linux containers; do not depend on native Windows Airflow.
- No Kafka, Spark, Flink, Kubernetes, CeleryExecutor, distributed workers, AI/LLM, vector DB, authentication or cloud deployment in core scope.
- No dashboard until every acceptance gate passes; even then, only if it takes <2 hours.
- Do not pre-create empty folders. A directory exists only when a real tracked artifact exists inside it.
- Repository-facing code, comments, README and commit messages: professional English.
- Describe the project as a reproducible portfolio/local pipeline, not a production deployment.

## 2. Official data sources

### Taipei YouBike 2.0
Official dataset page:
`https://data.taipei/dataset/detail?id=c6bc8aed-557d-41d5-bfb1-8da24f78f2fb`

Official JSON endpoint published by Taipei:
`https://tcgbusfs.blob.core.windows.net/dotapp/youbike/v2/youbike_immediate.json`

Important fields: `sno`, `sna`, `quantity`, `available_rent_bikes`, `available_return_bikes`, `sarea`, `mday`, `latitude`, `longitude`, `ar`, `act`, `srcUpdateTime`, `infoTime`.
Official metadata states a 1-minute update frequency.

### New Taipei YouBike 2.0
Official dataset page:
`https://data.ntpc.gov.tw/datasets/010e5b15-3823-4b20-b401-b1cf000550c5`

Official OpenAPI JSON route:
`https://data.ntpc.gov.tw/api/datasets/010e5b15-3823-4b20-b401-b1cf000550c5/json`

Important fields: `scity`, `sno`, `sna`, `sarea`, `ar`, `tot_quantity`, `sbi_quantity`, `bemp`, `mday`, `lat`, `lng`, `act`.
Official metadata states a 5-minute update frequency.

**Before implementation:** make one real request to each endpoint and inspect the actual current response envelope. If the New Taipei endpoint returns pagination or wrapper metadata, implement the official current shape rather than assuming a flat list.

## 3. Target architecture

```text
Taipei API ───────┐
                  ├─> Source adapters
New Taipei API ───┘        │
                           v
                  Normalized StationSnapshot
                           │
                           v
                  PostgreSQL raw snapshot
                  ON CONFLICT DO NOTHING
                           │
                           v
                         dbt
                  ┌────────┼─────────┐
                  v        v         v
                staging  dimension   fact
                                    │
                                    v
                              district mart
                           │
                           v
                    dbt data tests

Airflow DAG:
extract_and_load -> dbt_run -> dbt_test
```

Keep one small DAG with three logical tasks.

## 4. Canonical normalized contract

Create one domain model, preferably a frozen dataclass or Pydantic model:

```python
class StationSnapshot:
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
```

Rules:
- `source_city` exactly `taipei` or `new_taipei`.
- `station_id`, `station_name`, `district` required.
- capacity/bikes/docks >= 0.
- bikes <= capacity; docks <= capacity.
- Start with bikes + docks <= capacity. If live source semantics disprove it, document evidence and relax only this invariant.
- Parse source timestamps as Asia/Taipei; persist timezone-aware timestamps.
- `captured_at` = ingestion time.
- Idempotency key = **`(source_city, station_id, source_updated_at)`**, not `captured_at`.

## 5. PostgreSQL raw table

Create `sql/bootstrap.sql`:

```sql
CREATE TABLE IF NOT EXISTS raw_youbike_snapshot (
    source_city TEXT NOT NULL,
    station_id TEXT NOT NULL,
    station_name TEXT NOT NULL,
    district TEXT NOT NULL,
    address TEXT,
    capacity INTEGER NOT NULL CHECK (capacity >= 0),
    available_bikes INTEGER NOT NULL CHECK (available_bikes >= 0),
    available_docks INTEGER NOT NULL CHECK (available_docks >= 0),
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    active BOOLEAN NOT NULL,
    source_updated_at TIMESTAMPTZ NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_city, station_id, source_updated_at)
);
```

Use parameterized SQL and `ON CONFLICT DO NOTHING`.
A second load of identical source timestamps must insert **0 additional duplicate rows**.

## 6. dbt models

```text
dbt/
├── dbt_project.yml
├── profiles.example.yml
├── sources.yml
└── models/
    ├── staging/
    │   ├── stg_youbike_snapshots.sql
    │   └── schema.yml
    └── marts/
        ├── dim_station.sql
        ├── fct_station_availability.sql
        ├── mart_district_availability.sql
        └── schema.yml
```

### `stg_youbike_snapshots`
Thin clean/typed layer over raw. Create `station_key = source_city || ':' || station_id`.

### `dim_station`
Latest current row per city/station.
Fields: station_key, source_city, station_id, station_name, district, address, capacity, latitude, longitude, active.

### `fct_station_availability`
One row per source snapshot.
Fields: station_key, source_updated_at, captured_at, capacity, available_bikes, available_docks, availability_ratio.

### `mart_district_availability`
Group by source_city, district, `date_trunc('hour', source_updated_at)`.
Metrics: station_count, avg_available_bikes, avg_availability_ratio, empty_station_count, full_station_count.

## 7. dbt quality gates

Minimum:
- `not_null`: station key, source city, station id, source timestamp.
- `unique`: fact composite identity.
- `accepted_values`: source city = `taipei`, `new_taipei`.
- relationship: fact station key -> dim station.
- singular tests: no negative values; no bikes > capacity; no docks > capacity.
- source freshness using `source_updated_at`: warn after 15 minutes; error after 30 minutes.
- **CI must not depend on live freshness.** Use fixture-loaded PostgreSQL for deterministic CI; document live `dbt source freshness` separately.

## 8. Airflow scope

One DAG: `airflow/dags/youbike_pipeline.py`

```text
extract_and_load
      ↓
   dbt_run
      ↓
  dbt_test
```

Requirements:
- Task 1 calls reusable application code; no duplicated ingestion logic in DAG.
- dbt tasks may use `BashOperator`/subprocess with explicit commands.
- `catchup=False`.
- Schedule every 10 minutes for local demo.
- Network ingestion retries = 2, retry delay = 1 minute.
- Add at least one DAG import/structure test.
- Use Airflow 3.3.0 Python 3.12 Linux image or minimal derivative.
- A single-container `airflow standalone` demo is acceptable if clearly labeled local development and the DAG actually runs.

## 9. Lean repository structure

```text
youbike-data-pipeline/
├── README.md
├── pyproject.toml
├── uv.lock
├── docker-compose.yml
├── Dockerfile.airflow
├── .env.example
├── .gitignore
├── src/
│   └── youbike_pipeline/
│       ├── __init__.py
│       ├── config.py
│       ├── models.py
│       ├── sources.py
│       ├── database.py
│       └── pipeline.py
├── sql/
│   └── bootstrap.sql
├── airflow/
│   └── dags/
│       └── youbike_pipeline.py
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.example.yml
│   ├── sources.yml
│   └── models/
│       ├── staging/
│       └── marts/
├── data/
│   └── sample/
│       ├── taipei_sample.json
│       └── new_taipei_sample.json
├── tests/
│   ├── test_sources.py
│   ├── test_models.py
│   ├── test_database.py
│   └── test_airflow_dag.py
└── .github/
    └── workflows/
        └── ci.yml
```

If a file proves unnecessary, remove it rather than leaving a placeholder.

## 10. Stable interfaces

```python
def fetch_taipei(client: httpx.Client) -> list[StationSnapshot]: ...
def fetch_new_taipei(client: httpx.Client) -> list[StationSnapshot]: ...

def parse_taipei(payload: object, *, captured_at: datetime) -> list[StationSnapshot]: ...
def parse_new_taipei(payload: object, *, captured_at: datetime) -> list[StationSnapshot]: ...

def connect_database(database_url: str): ...
def bootstrap_database(conn) -> None: ...
def load_snapshots(conn, snapshots: Sequence[StationSnapshot]) -> int: ...

def run_ingestion(database_url: str) -> dict[str, int]: ...
```

`run_ingestion()` should return compact evidence such as parsed/inserted rows per source.

## 11. Implementation tasks

### Task 1 — Source adapters and domain model
- [ ] Initialize repo, Python 3.12, `uv`, `.gitignore`, `.env.example`.
- [ ] Add HTTP client, PostgreSQL driver, pytest/dev dependencies.
- [ ] Save small official-source fixtures.
- [ ] Write failing parser/model tests first.
- [ ] Implement `StationSnapshot`, Taipei parser and New Taipei parser.
- [ ] Run `uv run pytest tests/test_models.py tests/test_sources.py -q`.
- [ ] Commit: `feat: add normalized YouBike source adapters`

### Task 2 — PostgreSQL idempotent loading
- [ ] Write integration test against PostgreSQL.
- [ ] Assert first fixture load inserts N rows.
- [ ] Assert identical second load inserts 0 rows.
- [ ] Implement `bootstrap.sql`, connection and `load_snapshots`.
- [ ] Verify tests.
- [ ] Commit: `feat: add idempotent PostgreSQL snapshot loading`

### Task 3 — dbt transformation layer
- [ ] Configure dbt-postgres profile via environment variables.
- [ ] Create source, staging, dim, fact and district mart.
- [ ] Add generic and singular quality tests.
- [ ] Load fixtures into PostgreSQL.
- [ ] Run `dbt debug`, then `dbt build`.
- [ ] Query final model grains and inspect results.
- [ ] Commit: `feat: add dbt warehouse models and quality tests`

### Task 4 — Airflow orchestration
- [ ] Write DAG import/structure test first.
- [ ] Implement `extract_and_load -> dbt_run -> dbt_test`.
- [ ] Configure schedule/retries/catchup.
- [ ] Verify DAG parse in the same container used for demo.
- [ ] Trigger one manual DAG run against PostgreSQL.
- [ ] Commit: `feat: orchestrate the YouBike ELT pipeline with Airflow`

### Task 5 — Docker Compose reproducibility
- [ ] Add PostgreSQL 16 service.
- [ ] Add minimal Airflow 3.3.0 / Python 3.12 service.
- [ ] Mount only necessary code/dbt/DAG paths.
- [ ] Add health checks.
- [ ] Verify from clean state: `docker compose down -v` then `docker compose up --build -d`.
- [ ] Verify DB healthy, Airflow reachable, DAG visible and one pipeline run succeeds.
- [ ] Commit: `build: add reproducible Docker Compose environment`

### Task 6 — GitHub Actions CI
CI must be deterministic and secret-free.
- [ ] Start PostgreSQL service container.
- [ ] Install Python 3.12 dependencies.
- [ ] Run pytest.
- [ ] Bootstrap/load fixture data.
- [ ] Run dbt build against CI PostgreSQL.
- [ ] Validate DAG import.
- [ ] Do not call live Taipei/New Taipei APIs in CI.
- [ ] Commit: `ci: verify ingestion, dbt models, and DAG`

### Task 7 — Portfolio README
First screen must answer what problem is solved, how the architecture works and what evidence is verified.
Include:
- Mermaid architecture diagram;
- official data-source attribution;
- raw/idempotency design;
- dbt lineage;
- quality gates;
- Airflow DAG;
- tests/CI evidence;
- clean-run instructions;
- limitations;
- repo tree.

Do not lead with “I learned Airflow/dbt.” Lead with the engineering problem and evidence.

Suggested GitHub description:
`Reproducible YouBike ELT pipeline with PostgreSQL, dbt, Airflow, data-quality tests, Docker, and CI.`

Suggested topics:
`python`, `data-engineering`, `etl`, `postgresql`, `dbt`, `airflow`, `data-quality`, `docker`, `pytest`, `github-actions`

Commit: `docs: make the data pipeline portfolio-ready`

## 12. Final acceptance gates

- [ ] Unit tests pass.
- [ ] Parser tests use deterministic fixtures.
- [ ] Re-loading identical source timestamps produces no duplicate raw rows.
- [ ] `dbt build` passes against fixture-loaded PostgreSQL.
- [ ] DAG imports successfully.
- [ ] Docker Compose starts from clean state.
- [ ] One manual Airflow run successfully executes ingestion → dbt run → dbt test.
- [ ] README claims only verified evidence.
- [ ] `.env`, credentials, databases and local runtime files are ignored.
- [ ] GitHub Actions passes on final commit.

## 13. Scope-control stop rules

Stop and ask before expanding scope if:
- official API shape differs materially from this contract;
- dependency conflicts require abandoning Python 3.12;
- Docker Compose needs a materially different architecture;
- verification repeatedly fails and root cause is unclear;
- a proposed feature adds >2 hours and is not required by acceptance gates.

Do not solve blockers by adding frameworks.

## 14. Recommended sequence

```text
Day 1
Source adapters + validation
→ PostgreSQL schema/load
→ idempotency tests

Day 2
dbt staging/dim/fact/mart
→ dbt tests
→ Airflow DAG

Day 3
Docker Compose
→ CI
→ README/Mermaid
→ clean verification
```

## 15. First message for the new Codex conversation

> I am starting a new portfolio repo named `youbike-data-pipeline`. Use the attached implementation handoff as the authoritative scope. The goal is a 2–3 day Data Engineering portfolio project using Python 3.12, PostgreSQL, dbt, Airflow, pytest, Docker and GitHub Actions. Keep the scope lean, use TDD and frequent commits, and do not add AI, Kafka, Spark, Kubernetes or a dashboard before all core acceptance gates pass. First inspect the current workspace, confirm the official API response shapes, then present the execution checklist before writing implementation code. Stop and ask instead of guessing when a blocker changes the approved architecture.
