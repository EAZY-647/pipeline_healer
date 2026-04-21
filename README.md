# Pipeline Guardian

A self-healing data pipeline platform I built to learn and demonstrate real-world AIOps and data engineering. It ingests live crypto prices, runs transformations, monitors everything, and automatically detects failures.

---

## Why I built this

I wanted to go beyond tutorials and build something that actually resembles what data teams deal with in production — pipelines that break, data quality issues, and the need to monitor everything. So I built a full platform from scratch using tools I'd encounter on the job.

---

## What it does

```
CoinGecko API
     │
     ▼
Airflow DAG  ──── fetch → validate → load → dbt transform → dbt test
                                                │
                                          PostgreSQL
                                        ┌─────────────────┐
                                        │ raw             │  raw ingested rows
                                        │ staging         │  dbt cleaned view
                                        │ analytics       │  latest coin prices
                                        │ ops             │  run history + incidents
                                        └─────────────────┘
                                               │
                          ┌────────────────────┼──────────────────────┐
                          ▼                    ▼                      ▼
                  Incident Agent       Prometheus Exporter       Streamlit
                  (on failure)         → Grafana Dashboards      Dashboard
```

---

## Tech Stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 2.9.1 |
| Database | PostgreSQL 15 |
| Transformation & Testing | dbt Core + dbt-postgres |
| Incident Detection | Python + Pydantic |
| Metrics | Prometheus + custom exporter |
| Dashboards | Grafana 10.4 + Streamlit |
| Containerization | Docker Compose |
| CI | GitHub Actions |

---

## Project Structure

```
pipeline-guardian/
├── airflow/dags/
│   ├── crypto_ingestion_dag.py     # main pipeline
│   └── chaos_injection_dag.py      # intentional failure injection
├── agent/
│   ├── pipeline_agent.py           # incident triage logic
│   └── tools/chaos_inject.py       # chaos toolkit
├── dbt/models/
│   ├── staging/                    # cleaned source views
│   └── marts/                      # analytical fact tables
├── exporter/
│   └── exporter.py                 # Prometheus metrics from Postgres
├── dashboard/app.py                # Streamlit dashboard
├── observability/                  # Prometheus + Grafana config
├── .github/workflows/ci.yml        # GitHub Actions
└── docker-compose.yml              # full stack
```

---

## Getting Started

You need Docker Desktop installed and running. That's it.

```bash
git clone https://github.com/EAZY-647/pipeline_healer.git
cd pipeline_healer
cp .env.example .env
# fill in the values in .env
docker compose up -d
```

First start takes around 3 minutes — Airflow installs dbt on startup.

### URLs

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |
| Streamlit | http://localhost:8501 | — |

### Trigger the pipeline

Airflow → DAGs → `crypto_ingestion_pipeline` → hit the play button.

---

## How the Pipeline Works

### `crypto_ingestion_pipeline` (runs daily or on demand)

| Task | What it does |
|---|---|
| `fetch_market_data` | Pulls BTC, ETH, SOL prices from CoinGecko |
| `validate_rows` | Checks prices are non-null and greater than zero |
| `load_rows_to_postgres` | Inserts into `raw.coingecko_prices` |
| `run_dbt_transformations` | Builds staging view + analytics mart |
| `run_dbt_tests` | Runs not_null and unique checks |

Every run logs to `ops.pipeline_runs`. Failures trigger the incident agent which writes to `ops.incident_reports`.

### dbt Models

| Model | Schema | Description |
|---|---|---|
| `stg_coingecko_prices` | staging | Normalized raw data |
| `fct_latest_coin_prices` | analytics | Latest price per coin, deduplicated |

---

## Chaos Engineering

I added a second DAG for injecting controlled failures so I could test the self-healing agent properly.

### `chaos_injection_pipeline` (manual trigger only)

| Task | What it injects |
|---|---|
| `inject_null_spike` | Inserts zero-price rows |
| `inject_duplicate_row` | Duplicates the latest record |
| `inject_schema_drift` | Renames the `current_price` column to break dbt |
| `rollback_schema_drift` | Fixes the column name |

You can also inject schema drift directly:

```bash
# break it
docker exec pipeline-guardian-postgres-1 psql -U pipeline_user -d pipeline_db \
  -c "ALTER TABLE raw.coingecko_prices RENAME COLUMN current_price TO current_price_broken;"

# run crypto_ingestion_pipeline → it fails → agent writes an incident report

# fix it
docker exec pipeline-guardian-postgres-1 psql -U pipeline_user -d pipeline_db \
  -c "ALTER TABLE raw.coingecko_prices RENAME COLUMN current_price_broken TO current_price;"
```

---

## Monitoring

### Prometheus Metrics

The custom exporter at `:8000/metrics` reads from PostgreSQL and exposes:

| Metric | What it tracks |
|---|---|
| `pipeline_runs_total{status}` | Runs by status (success / failed) |
| `pipeline_success_rate` | Success % |
| `pipeline_avg_duration_seconds` | Average run duration |
| `pipeline_last_run_timestamp` | When the last run started |
| `crypto_price_usd{coin, symbol}` | Latest price per coin |
| `raw_rows_total` | Total ingested rows |

### Grafana Dashboard

Auto-provisioned at http://localhost:3000 → Dashboards → **Pipeline Healer Overview**

- Success / failure counts and success rate
- Run duration chart over time
- Recent runs table
- Latest coin prices from the dbt mart
- Crypto price history (BTC / ETH / SOL line chart)

---

## Querying the Data

```bash
docker compose exec postgres psql -U pipeline_user -d pipeline_db

-- raw rows
SELECT COUNT(*), MAX(fetched_at) FROM raw.coingecko_prices;

-- latest prices
SELECT * FROM analytics.fct_latest_coin_prices;

-- run history
SELECT run_id, status, duration_seconds, started_at
FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 10;

-- incident reports (created after first failure)
SELECT * FROM ops.incident_reports ORDER BY generated_at_utc DESC;
```

---

## Incident Agent

Located at `agent/pipeline_agent.py`.

When a DAG fails, the `PipelineGuardianAgent` fires automatically. It looks at the error, figures out what went wrong, and writes a structured report to the database. It also supports Slack notifications.

Detection rules it handles:
- dbt test failures → data quality issue
- Connection / timeout errors → infrastructure problem
- Schema drift → column renamed or removed

Built with Pydantic for structured output. Designed to be extended with LangGraph and LLM-based classification later.

---

## CI

GitHub Actions runs on every push:
- Python syntax check
- Docker Compose validation
- YAML lint

---

## Useful Commands

```bash
docker compose up -d        # start everything
docker compose ps           # check container status
docker compose logs -f airflow-scheduler   # follow scheduler logs
docker compose down         # stop everything
docker compose down -v      # stop + delete all data
```

---

## Notes

- Protobuf warnings appear during Airflow startup when dbt installs. They don't affect anything.
- `ops.incident_reports` only gets created after the first pipeline failure.

---

## What's next

- Hook up LangGraph for proper agent graph orchestration
- Use an LLM to classify root causes instead of just rules
- Auto-create GitHub issues from the agent when a failure is detected
- Add MTTR tracking to Grafana

---

Built by **Ayush** | [@EAZY-647](https://github.com/EAZY-647)
