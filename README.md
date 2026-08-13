# YouBike Data Pipeline｜雙北 YouBike 資料工程管線

[![CI](https://github.com/VincentJ9209/youbike-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/VincentJ9209/youbike-data-pipeline/actions/workflows/ci.yml)

> **Reproducible ELT × PostgreSQL × dbt × Airflow × Docker × CI/CD**  
> 以臺北市與新北市官方 YouBike 即時資料為來源，建立可重現、可測試、具資料品質驗證與自動化發布流程的 Data Engineering 作品。

YouBike Data Pipeline 是一個以 **Data Engineering evidence** 為核心的作品集專案。Python source adapters 將臺北與新北不同格式的 YouBike 資料正規化為統一 contract，寫入 PostgreSQL raw snapshots；dbt 負責 analytical models 與 data-quality tests；Airflow 編排端到端工作流；GitHub Actions 驗證測試與 build，並在通過後將 Airflow image 發布至 Docker Hub。

The project demonstrates a compact but complete ELT workflow: **source normalization → idempotent persistence → analytical modeling → data-quality validation → orchestration → containerization → hosted CI → image publishing**.

---

## 專案概覽｜Portfolio Snapshot

| 項目 Item | 已驗證內容 Verified Evidence |
|---|---|
| **Data Sources** | 臺北市、新北市官方 YouBike 2.0 即時資料 |
| **Ingestion** | Python adapters → canonical `StationSnapshot` |
| **Persistence** | PostgreSQL `raw.youbike_station_snapshots` |
| **Idempotency** | Primary key：`(source_city, station_id, source_updated_at)` |
| **Transformation** | dbt staging / dimension / fact / district mart |
| **Data Quality** | 15 dbt tests；not-null、unique、accepted values、non-negative、capacity bounds、relationship |
| **Orchestration** | Airflow 3.3.0：`extract_and_load → dbt_run → dbt_test` |
| **Automated Tests** | Hosted CI：`8 passed` |
| **dbt Build** | Hosted CI：`PASS=19 WARN=0 ERROR=0` |
| **Containerization** | Docker Compose + custom Airflow image |
| **CI/CD** | GitHub Actions `test` → `publish-airflow-image` |
| **Registry** | `vincent930/youbike-data-pipeline-airflow` |

---

## 問題定義｜Problem

公共即時 API 可以快速取得資料，但要把它變成可信任的分析資料流程，仍需要處理：

- 不同城市 API schema 不一致；
- 相同 source snapshot 可能被重複抓取；
- raw data 與 analytical model 需要明確分層；
- 欄位空值、負值、容量關係與 key uniqueness 需要自動驗證；
- 排程、測試與容器環境必須可重現；
- CI 不應依賴 live API availability，否則外部服務波動會造成不穩定的測試結果。

本專案將這些問題拆成小而明確的工程邊界，以 deterministic fixtures、database idempotency、dbt tests、Airflow orchestration 與 hosted CI 驗證整條資料鏈。

The goal is not to build a large platform. The goal is to make a small ELT pipeline **repeatable, testable, observable through explicit evidence, and easy for a reviewer to reproduce**.

---

## 系統架構｜Architecture

```mermaid
flowchart LR
    T[Taipei YouBike API<br/>臺北 YouBike] --> A[Python Source Adapters]
    N[New Taipei YouBike API<br/>新北 YouBike] --> A

    A --> C[Canonical StationSnapshot]
    C --> P[(PostgreSQL<br/>raw.youbike_station_snapshots)]

    P --> S[dbt Staging]
    S --> D[dim_station]
    S --> F[fct_station_availability]
    D --> M[mart_district_availability]
    F --> M

    S --> Q[dbt Data Quality Tests]
    D --> Q
    F --> Q
    M --> Q

    AF[Airflow 3 DAG] --> A
    AF --> S
    AF --> Q

    CI[GitHub Actions] --> PT[pytest + PostgreSQL 16]
    CI --> DBT[dbt build]
    CI --> AI[Airflow DAG Import Validation]

    PT --> PUB[Publish Airflow Image]
    DBT --> PUB
    AI --> PUB

    PUB --> DH[Docker Hub<br/>latest + sha tag]
```

### 核心資料流｜Core Data Flow

```text
Official YouBike APIs
        ↓
Python source adapters
        ↓
Canonical StationSnapshot
        ↓
PostgreSQL raw snapshots
        ↓
dbt staging / dim / fact / mart
        ↓
dbt data-quality tests
        ↓
Airflow orchestration
        ↓
Docker
        ↓
GitHub Actions
        ↓
Docker Hub
```

---

## 資料來源與 Contract｜Sources & Data Contract

官方來源：

- [臺北市 YouBike 2.0 即時資訊](https://data.taipei/dataset/detail?id=c6bc8aed-557d-41d5-bfb1-8da24f78f2fb)
- [新北市 YouBike 2.0 即時資訊](https://data.ntpc.gov.tw/datasets/010E5B15-3823-4B20-B401-B1CF000550C5)

兩個 source adapter 都輸出相同的 `StationSnapshot` contract。主要 canonical fields 包含：

```text
source_city
station_id
station_name
district
address
capacity
available_bikes
available_docks
latitude
longitude
active
source_updated_at
captured_at
```

### Source-specific normalization

臺北實際 API 的容量欄位使用：

```text
Quantity
```

新北則使用：

```text
tot_quantity
```

這些 source-specific 差異被封裝在 adapter layer，後續 PostgreSQL 與 dbt 不需要知道原始 API 的欄位命名。

---

## 冪等寫入｜Idempotent PostgreSQL Loading

Raw snapshots 儲存在：

```text
raw.youbike_station_snapshots
```

資料唯一性使用：

```text
(source_city, station_id, source_updated_at)
```

設計目的：

> 相同 source snapshot 即使被重新 ingestion，也不應產生第二份 raw record。

因此 ingestion 以 idempotent insert behavior 避免重複資料。

### 為什麼不用 `captured_at` 當唯一 key？

`captured_at` 代表系統何時抓取資料；同一份來源 snapshot 若在不同時間重跑，`captured_at` 會不同。

使用 `source_updated_at` 才能讓：

```text
same source state
+ same station
+ same city
= same raw snapshot identity
```

這也是本專案最重要的 Data Engineering design decision 之一。

---

## dbt 資料模型｜dbt Models

本專案建立四個主要 models：

| Model | 用途 Purpose |
|---|---|
| `stg_youbike_snapshots` | 正規化 raw snapshot，提供後續模型一致欄位 |
| `dim_station` | 站點維度資訊 |
| `fct_station_availability` | 站點各時間點的可借／可還狀態 |
| `mart_district_availability` | 行政區層級的 availability aggregation |

資料流：

```text
raw.youbike_station_snapshots
            ↓
stg_youbike_snapshots
       ↙           ↘
dim_station     fct_station_availability
       ↘           ↙
mart_district_availability
```

---

## 資料品質｜Data Quality

dbt quality checks 涵蓋：

- `not_null`
- `unique`
- `accepted_values`
- relationship validation
- non-negative values
- bikes ≤ capacity
- docks ≤ capacity
- fact identity uniqueness

Hosted GitHub Actions 對最終 commit 的驗證結果：

```text
Found:
4 models
15 data tests
1 source

Done.
PASS=19
WARN=0
ERROR=0
SKIP=0
TOTAL=19
```

這些 tests 的目的不是增加測試數字，而是將資料契約轉換成 executable assertions。

---

## Airflow 編排｜Airflow Orchestration

DAG：

```text
youbike_pipeline
```

排程：

```text
every 10 minutes
catchup = false
retries = 2
```

固定 task chain：

```text
extract_and_load
      ↓
   dbt_run
      ↓
  dbt_test
```

Airflow 使用 3.3.0 `airflow.sdk` API，並保持 ingestion logic 位於獨立 Python package，使它可以脫離 Airflow 被單獨測試。

### 本機端到端驗證｜Local End-to-End Verification

在 fresh Docker Compose PostgreSQL volume 上，手動 DAG run 已完成：

```text
extract_and_load  → success
dbt_run           → success
dbt_test          → success
```

這項結果屬於 local integration evidence；hosted CI 則另外驗證 production Airflow image 的 metadata migration 與 DAG import。

---

## 自動測試與 CI｜pytest & GitHub Actions

目前 GitHub Actions workflow：

```text
push / pull_request
        ↓
       test
```

`test` job 執行：

1. 啟動 PostgreSQL 16 service；
2. 安裝 Python 3.12 與 locked dependencies；
3. 執行 pytest；
4. 載入 deterministic dbt fixtures；
5. 執行 `dbt debug`；
6. 執行 `dbt build`；
7. build production Airflow image；
8. 執行 Airflow metadata migration；
9. 驗證 DAG import errors。

### Verified hosted result

Reference verification run `31700861609`（commit `e12527d`）完成 hosted CI 與 Docker Hub publish 驗證。後續 README / documentation commit 會產生新的 SHA，因此此處將它保留為 **reference evidence**，不把它宣稱為永遠不變的 repository HEAD。

pytest：

```text
........
8 passed in 0.45s
```

dbt：

```text
PASS=19 WARN=0 ERROR=0 SKIP=0 TOTAL=19
```

GitHub Actions：

```text
test                  → success
publish-airflow-image → success
```

> `test` job 使用 deterministic fixtures，不呼叫 live YouBike API，也不需要外部服務 secrets。

---

## CI/CD 與 Docker Hub｜Container Publishing

當：

```text
event = push
branch = master
test = success
```

才會執行：

```text
publish-airflow-image
```

Pull Request 不會發布 Docker image。

Publish job 使用：

- `docker/setup-buildx-action`
- `docker/login-action`
- `docker/metadata-action`
- `docker/build-push-action`

Docker Hub authentication 只透過 GitHub repository secrets：

```text
DOCKERHUB_USERNAME
DOCKERHUB_TOKEN
```

Credentials 不寫入 repository、README、Dockerfile 或 workflow source。

### Public image

[vincent930/youbike-data-pipeline-airflow](https://hub.docker.com/r/vincent930/youbike-data-pipeline-airflow)

```powershell
docker pull vincent930/youbike-data-pipeline-airflow:latest
```

Tag policy：

```text
vincent930/youbike-data-pipeline-airflow:latest
vincent930/youbike-data-pipeline-airflow:sha-<short-commit-sha>
```

Reference publish run `31700861609` 曾發布 `sha-e12527d`；該次 `latest` 與 SHA tag 指向相同 digest：

```text
sha256:0090e507fb122cebaa0b84306d9c4e1ffd3d333bdc4cb520157c3ad731cf9cb3
```

Image exclusively builds from：

```text
Dockerfile.airflow
```

---

## 使用 Docker Compose｜Run Locally with Docker

需求：

- Docker Desktop
- Docker Compose

建立本機環境：

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

解除 DAG pause：

```powershell
docker compose exec airflow airflow dags unpause youbike_pipeline
```

手動觸發：

```powershell
docker compose exec airflow airflow dags trigger `
  --run-id manual__local_demo `
  youbike_pipeline
```

查看 DAG run task states：

```powershell
docker compose exec airflow airflow tasks states-for-dag-run `
  youbike_pipeline `
  manual__local_demo
```

Airflow UI：

```text
http://localhost:8080
```

`airflow standalone` 第一次啟動會產生本機 administrator credentials，可透過：

```powershell
docker compose logs airflow
```

查看當次 credentials。

`.env` 僅供 local runtime 使用，已排除於 Git。

---

## 不使用 Docker 的測試方式｜Run Tests & dbt without Docker

準備可連線的 PostgreSQL 16，設定環境變數：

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

uv run dbt debug --project-dir dbt --profiles-dir dbt
uv run dbt build --project-dir dbt --profiles-dir dbt
```

如需檢查 live snapshot freshness：

```powershell
uv run dbt source freshness --project-dir dbt --profiles-dir dbt
```

Freshness **刻意不放入 CI**，避免 CI 成敗取決於外部 API latency、availability 或 provider-side update timing。

---

## Repository 導覽｜Repository Layout

```text
youbike-data-pipeline/
├── src/
│   └── youbike_pipeline/        # adapters, contract, ingestion, PostgreSQL loader
├── sql/
│   └── bootstrap.sql            # raw schema + idempotent target table
├── dbt/                         # staging, dim/fact, mart, data-quality tests
├── airflow/
│   └── dags/
│       └── youbike_pipeline.py  # Airflow 3 orchestration
├── tests/                       # unit, parser, DB integration, DAG tests
├── data/
│   └── sample/                  # deterministic API fixtures
├── scripts/
│   └── load_sample_data.py
├── .github/
│   └── workflows/
│       └── ci.yml               # hosted CI + Docker Hub publishing
├── Dockerfile.airflow
├── docker-compose.yml
├── pyproject.toml
└── uv.lock
```

---

## 技術棧｜Tech Stack

### Data Engineering

`Python 3.12` · `PostgreSQL 16` · `dbt-postgres` · `Apache Airflow 3.3.0`

### Quality & Testing

`pytest` · `dbt tests` · deterministic fixtures · idempotency integration test

### Container & CI/CD

`Docker` · `Docker Compose` · `GitHub Actions` · `Docker Buildx` · `Docker Hub`

---

## 關鍵工程決策｜Key Engineering Decisions

### 1. Adapter boundary

臺北與新北 API schema 差異停留在 source adapter 層，不讓 downstream models 綁死 provider-specific 欄位。

### 2. Source timestamp as snapshot identity

以 `source_updated_at` 建立 snapshot identity，讓重跑同一份來源狀態仍保持 idempotent。

### 3. dbt handles analytics, Python handles ingestion

Python 負責 extraction / normalization / persistence；dbt 負責 relational transformation 與 analytical data quality，避免責任混在同一層。

### 4. CI uses fixtures, not live APIs

Hosted CI 驗證自己的 code 與 contracts，不把第三方 API availability 當測試 dependency。

### 5. Publish only after validation

Docker image 必須先通過既有 `test` job，才進入 registry publishing。

---

## 專案邊界｜Verified Boundaries

- 這是一個 **reproducible local portfolio pipeline**，不是 production deployment。
- 沒有宣稱 high availability、distributed processing、production monitoring 或 production SLA。
- CI 使用 deterministic fixtures，不以 live API 作為成功條件。
- Docker Hub publish job 使用 GitHub Secrets；`test` job 本身不需要外部服務 credentials。
- 沒有 Kafka、Spark、Flink、Kubernetes 或 streaming architecture。
- 沒有 cloud deployment、Terraform 或 managed Airflow。
- 沒有 dashboard；district mart 用來證明 analytical modeling，而不是建立 BI product。
- API availability、request volume、source freshness 與 upstream schema changes 仍由官方資料提供者控制。

---

## 專案定位｜Portfolio Role

這個專案在作品集中主要證明：

> **Data Engineering：資料來源整合、資料契約、冪等寫入、資料模型、品質驗證、工作流編排、容器化、CI/CD 與 artifact publishing。**

它與另外兩個作品形成互補：

```text
FleetVision
Computer Vision + Data Governance + Human-in-the-Loop

RAG Knowledge Assistant
RAG / LLM + Retrieval Evaluation + FastAPI

YouBike Data Pipeline
Data Engineering + ELT + Orchestration + CI/CD
```

---

## Current Status｜目前狀態

```text
Portfolio v1.0 complete
Technical development: maintenance mode
Core acceptance gates: complete
Hosted CI: passing
Docker Hub publishing: enabled and verified
```

目前不規劃增加 Kafka、Spark、Kubernetes、AWS、Grafana 或其他與核心作品證據無直接關聯的框架。

下一步以 **portfolio review、面試說明與求職投遞** 為主。
