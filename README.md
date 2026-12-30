# YouBike Pipeline｜共享單車資料管線

把臺北市與新北市的 YouBike 即時資料，整理成可重跑、可檢查、可分析的歷史資料。

適合想看小型 ELT 完整做法的人，從擷取、儲存、建模到排程都能在本機重現。v1.0 已完成，目前為維護狀態，沒有部署到雲端。

[快速開始](#快速開始) ・ [系統架構](#系統架構) ・ [設計取捨](#設計取捨) ・ [限制](#限制) ・ [CI 紀錄](https://github.com/VincentJ9209/youbike-data-pipeline/actions)

## 核心能力

- **統一兩市格式**：欄位差異留在 Python adapter，後續流程只處理同一種 `StationSnapshot`。
- **重跑不重複**：以城市、站點與來源更新時間作為唯一鍵，同一份快照只保留一筆。
- **分層資料模型**：dbt 建立 staging、站點維度、可借還事實表與行政區彙總，共 4 個模型。
- **資料品質檢查**：15 項 dbt 測試，涵蓋空值、唯一性、關聯、負值與容量上限。
- **自動排程**：Airflow 每 10 分鐘依序執行擷取、建模與測試，失敗時重試 2 次。
- **驗證後發布**：CI 通過才把 Airflow image 推送到 [Docker Hub](https://hub.docker.com/r/vincent930/youbike-data-pipeline-airflow)。

## 快速開始

需要 Docker Desktop。先複製環境變數範例，並修改 `.env` 內的資料庫密碼。

```bash
# 建立環境變數檔
cp .env.example .env

# 啟動 PostgreSQL 與 Airflow
docker compose up --build -d

# 啟用排程
docker compose exec airflow airflow dags unpause youbike_pipeline
```

Airflow 畫面在 `http://localhost:8080`，首次啟動的登入資訊會寫在 `docker compose logs airflow`。

<details>
<summary><b>進階用法</b>：手動觸發、不用 Docker 執行測試</summary>

<br>

手動觸發一次：

```bash
docker compose exec airflow airflow dags trigger youbike_pipeline
```

不用 Docker 執行測試，需要 Python 3.12 與 uv：

```bash
# 安裝
uv sync --python 3.12 --dev

# 測試；沒有設定 DATABASE_URL 時，會略過 1 項資料庫整合測試
uv run pytest -q
```

執行 dbt 前，先設定 `DATABASE_URL`，以及 `DBT_HOST`、`DBT_PORT`、`DBT_USER`、`DBT_PASSWORD`、`DBT_DATABASE`、`DBT_SCHEMA`，並指向可用的 PostgreSQL 16：

```bash
# 載入固定測試資料
uv run python scripts/load_sample_data.py

# 建立模型並執行資料測試
cp dbt/profiles.example.yml dbt/profiles.yml
uv run dbt build --project-dir dbt --profiles-dir dbt
```

</details>

## 系統架構

```mermaid
flowchart TB
    T[臺北 YouBike API] --> A[Python adapters]
    N[新北 YouBike API] --> A
    A --> R[(PostgreSQL 原始快照)]
    R --> S[dbt staging]
    S --> D[站點維度]
    S --> F[可借還事實表]
    F --> M[行政區彙總]
```

Airflow 負責執行順序，擷取程式是獨立套件，不啟動 Airflow 也能測試。

### 技術棧

- **擷取**：Python 3.12、httpx、psycopg 3
- **儲存與建模**：PostgreSQL 16、dbt-postgres
- **排程**：Apache Airflow 3.3.0
- **測試與交付**：pytest、Docker Compose、GitHub Actions、Docker Hub

### 主要目錄

```text
src/youbike_pipeline/   擷取、格式統一、寫入
dbt/                    資料模型與品質測試
airflow/dags/           排程
sql/                    資料表定義
data/sample/            固定測試資料
tests/                  Python 測試
```

## 設計取捨

1. **用來源更新時間判斷重複**：抓取時間每次都不同，拿來當唯一鍵，重跑就會多出資料。
2. **CI 使用固定資料**：測試驗證自己的程式，不受外部 API 停機影響。
3. **Python 擷取、dbt 建模**：兩者分工清楚，出錯時容易定位。

## 限制

- 這是本機可重現的作品，沒有正式環境的監控與高可用設計。
- 沒有儀表板，行政區彙總表是目前的最終產出。
- 來源欄位若變動，需要更新對應的 adapter。
