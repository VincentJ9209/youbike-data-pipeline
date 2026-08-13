# YouBike Data Pipeline

一個以官方公開資料為來源的本地可重現 ELT 專案：Python 擷取臺北市與新北市 YouBike 即時站點資料、寫入 PostgreSQL、以 dbt 建模，並由 Airflow 排程與驗證。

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

- 官方來源： [臺北市 YouBike2.0 即時資訊](https://data.taipei/dataset/detail?id=c6bc8aed-557d-41d5-bfb1-8da24f78f2fb) 與 [新北市 YouBike2.0 即時資訊](https://data.ntpc.gov.tw/datasets/010E5B15-3823-4B20-B401-B1CF000550C5) 。
- 兩個來源先各自由 adapter 正規化為相同 `StationSnapshot` contract；臺北容量欄位依官方實際 payload 使用 `Quantity`，新北使用 `tot_quantity`。
- 原始快照寫入 `raw.youbike_station_snapshots`。主鍵為 `(source_city, station_id, source_updated_at)`，重複執行不會產生重複資料。
- dbt models 提供 `stg_youbike_snapshots`、`dim_station`、`fct_station_availability`、`mart_district_availability`；品質檢查涵蓋 not-null、unique、accepted values、非負值與容量上下限。

## Airflow DAG

`youbike_pipeline` 每 10 分鐘執行一次，禁用 catchup，並有兩次 retry。任務順序固定如下：

```text
extract_and_load → dbt_run → dbt_test
```

在 Docker Compose 的全新 PostgreSQL volume 上，已手動觸發並驗證此三個 task 皆為 `success`。DAG 使用 Airflow 3.3.0 的 `airflow.sdk` API；擷取邏輯仍在可獨立測試的 Python package 中。

## Run locally with Docker

需求： Docker Desktop 與 Docker Compose。

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
docker compose exec airflow airflow dags unpause youbike_pipeline
docker compose exec airflow airflow dags trigger --run-id manual__local_demo youbike_pipeline
docker compose exec airflow airflow tasks states-for-dag-run youbike_pipeline manual__local_demo
```

Airflow UI 位於 `http://localhost:8080`。`airflow standalone` 會在第一次啟動時產生本機管理者帳號；請以 `docker compose logs airflow` 取得該次啟動的登入資訊。`.env` 僅供本機使用，不會被 Git 追蹤。

## Run tests and dbt without Docker

先準備可連線的 PostgreSQL 16，然後設定 `DATABASE_URL` 與 `DBT_*` 環境變數。以下 PowerShell 範例使用 deterministic fixture，而非呼叫 live API：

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

若要檢查 live 資料的新鮮度，可在已載入近期快照後執行：

```powershell
uv run dbt source freshness --project-dir dbt --profiles-dir dbt
```

此檢查刻意不放入 CI，避免 CI 依賴外部 API 時效或網路狀態。

## CI

`.github/workflows/ci.yml` 在 `push` 與 `pull_request` 執行：

- 鎖定版 Python 3.12 dependencies。
- 啟動 PostgreSQL 16 service，執行完整 pytest（包含真實資料庫冪等性測試）。
- 載入本機 sample fixtures，執行 `dbt debug` 與 `dbt build`。
- 建置 Airflow production image，執行 DAG import validation。

工作流程不會呼叫 live YouBike API，也不需要任何 secret。

## Repository layout

```text
src/youbike_pipeline/     # API adapters、contract、ingestion、PostgreSQL loader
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

本專案是本機作品集用的可重現資料管線，不宣稱為 production deployment。CI 與 dbt fixture 驗證均離線；實際 API 的可用性、資料量與欄位發布狀態仍由資料提供方決定。
