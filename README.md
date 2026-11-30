# Local, open‑source rebuild of "From Events to Customer Profiles"

Same pipeline as the article — collect → transform → validate → land → model → resolve identity → activate → dashboard — but every SaaS piece is swapped for something that runs on a laptop with no Docker and no cloud account.

### 1. Component mapping

| Article (SaaS) | Local replacement in this build |
|----------------|---------------------------------|
| AWS Lambda (event producer) | Mini FaaS runtime: FastAPI /invoke/{fn} + a lambda_handler(event, context) that is a near‑verbatim port of the article's code. Drop‑in swappable for Lithops (localhost backend), python-lambda-local, or Nuclio |
| EventBridge Scheduler | APScheduler interval jobs (pause/resume via API) |
| RudderStack HTTP Event Stream source | FastAPI collector speaking the RudderStack HTTP spec: /v1/track, /v1/identify, /v1/batch, Basic‑auth write key, messageId dedupe |
| RudderStack JS Transformations | Python transformation chain (normalize → enrich → mask_pii → filter) |
| Validation / Tracking plan | Tracking‑plan validator + dead‑letter prefix in RustFS |
| S3 destination (fan‑out) | RustFS bucket cdp-raw |
| Databricks destination / Delta tables | RustFS bucket cdp-lake + DuckDB (Parquet exports back to RustFS) |
| Databricks Jobs / notebooks | DuckDB SQL jobs, scheduled inside a "warehouse API" process |
| RudderStack SQL Models | .sql files materialised as DuckDB tables (model_*) |
| Reverse ETL | reverse_etl/sync.py → SQLite "marketing app" + CSV on RustFS (+ optional webhook), with change detection |
| Profiles / identity graph | Union‑find identity resolution over anonymous_id ↔ user_id ↔ email |
| Live Events / monitoring UI | Streamlit dashboard (Customer 360, audiences, governance, SQL console) |

```txt
FaaS (Lambda alt.)        Collector (RudderStack alt.)              Warehouse (Databricks alt.)
functions/mobile_events   FastAPI :8000                             FastAPI :8001 + DuckDB
  │  POST /v1/track         ├─ transform (Python)                     ├─ ingest NDJSON from RustFS
  │  Basic write-key        ├─ validate / tracking plan               ├─ bronze → silver → identity
  └────────────────────────►├─ dedupe by messageId                    ├─ customer_profiles (360)
       APScheduler          ├─► RustFS cdp-lake/staged/*.ndjson ─────►├─ SQL models (model_*)
                            ├─► RustFS cdp-raw/events/*.ndjson        └─ Parquet export → RustFS
                            └─► RustFS cdp-raw/rejected/*  (DLQ)                 │
                                                                                 ▼
Streamlit :8501 ◄────────────────────────────────────── Reverse ETL → SQLite CRM + CSV on RustFS
```

> Why one process owns DuckDB: DuckDB is single‑writer. Instead of fighting file locks, the warehouse process exposes /query over HTTP — exactly the role a Databricks SQL warehouse plays. Streamlit and Reverse ETL are just clients.

### 2. Project layout

```txt
local-cdp/
├── requirements.txt
├── .env.example
├── Makefile
├── config.py
├── storage.py
├── run.py
├── scripts/start_rustfs.sh
├── collector/{__init__,transformations,validation,app}.py
├── functions/{__init__,mobile_events}.py
├── faas/{__init__,runtime}.py
├── warehouse/
│   ├── __init__.py  db.py  jobs.py  identity.py  api.py
│   └── sql/
│       ├── 10_silver_mobile_events.sql
│       ├── 20_customer_profiles.sql
│       └── models/{ai_engaged_customers,engaged_non_premium}.sql
├── reverse_etl/{__init__,sync}.py  syncs.yaml
└── dashboard/app.py
```


### 3. Setup

#### 3.1 RustFS (native binary, no Docker)

Grab the release binary for your platform from the RustFS releases page (github.com/rustfs/rustfs), put it on your PATH, then:

```bash
mkdir -p data/rustfs
export RUSTFS_ACCESS_KEY=rustfsadmin
export RUSTFS_SECRET_KEY=rustfsadmin
rustfs --address 127.0.0.1:9000 ./data/rustfs
```

Flag names/defaults differ slightly between RustFS releases — check ```rustfs --help```. **Only three things matter to this project**: the S3 endpoint, the access key, the secret key. Put them in ```.env.``` If you want to run the pipeline before installing RustFS, set ```STORAGE_BACKEND=filesystem``` and everything else works unchanged (same keys, same DuckDB SQL, local paths instead of ```s3://```).

#### 3.2 Python

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

### 4. The "Lambda" and its runtime (AWS Lambda alternative)

```functions/mobile_events.py``` — the article's handler, ported. Stdlib only, same env‑var names, same return shape. It also emits legacy ```article_view``` / ```articleId``` payloads, anonymous traffic, ```identify``` calls and a few deliberately broken events so transformations, identity resolution and the DLQ all have something to do.

### 5. The collector (RudderStack Event Stream alternative)

collector/validation.py

### 6. The warehouse (Databricks alternative): DuckDB on RustFS
warehouse/db.py

### 7. Reverse ETL (activation)
reverse_etl/syncs.yaml

### 8. Streamlit dashboard
dashboard/app.py


### 9. Start

```bash
# make rustfs      # terminal 1  (native RustFS binary) -- start RUSTFS server locally on openSUSE-Tumbleweed
make run         # terminal 2  (collector + warehouse + faas + streamlit)
```

Then open **http://localhost:8501**. Events flow automatically every 5 s; the warehouse job runs every 10 s. Hit **Activate** on the Audiences page to push the AI‑engaged audience into the SQLite "marketing app" and a CSV in RustFS.

Sanity checks that mirror the article's screenshots:

```bash
# "check S3 for the events"
python -c "from storage import store; print(store.list_keys('cdp-raw','events/')[-3:])"
# "check Databricks for the Delta table"
curl -s localhost:8001/query -H 'content-type: application/json' \
  -d '{"sql":"SELECT event_name, count(*) FROM mobile_events GROUP BY 1"}'
```



#### Verify

```bash
curl -s -X POST localhost:8002/invoke/mobile_events -H 'content-type: application/json' -d '{"count":30}'
sleep 12
curl -s localhost:8001/tables
curl -s localhost:8001/jobs/status?limit=1

```


#### Verify rustfs
```bash
uv run python scripts/check_storage.py
```


You should see bronze_events, mobile_events, identity_map, customer_profiles and the two model_* tables with non-zero rows. If jobs/status shows an entry under errors, paste it and I'll fix that step next.


## 10. Notes, trade‑offs, next steps
* Delivery semantics: at‑least‑once. The collector re‑queues failed batches; messageId dedupe in the collector plus the NOT EXISTS anti‑join in silver make the warehouse effectively idempotent. ingest_log makes object ingestion replay‑safe.
* Schema drift: solved by a fixed envelope + DuckDB read_json(columns=…) with JSON-typed properties/traits/context, so new event properties never break ingestion.
* Identity resolution here is deterministic union‑find (anon ↔ user ↔ email). Real Profiles adds merge rules, limits on cluster size, and identity stitching over time — the identity_map table is the seam where you'd add that.
* Scale: single node, single DuckDB writer. Past a few million events, compact staged/*.ndjson into Parquet partitions and query them as external tables — the export job already shows the pattern.
* Where the article goes next (agents/MCP): every capability is already an HTTP endpoint with a schema (/invoke, /v1/track, /query, /jobs/run, run_sync). Wrap those four in an MCP server and a coding agent can build, inspect and operate this pipeline without touching a UI — which is exactly the "agentic CDP" thesis, minus the vendor.
