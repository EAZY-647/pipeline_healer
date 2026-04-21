# Architecture

## High-level flow

1. Airflow DAG `crypto_ingestion_pipeline` runs daily.
2. It fetches CoinGecko data and writes to `raw.coingecko_prices`.
3. It runs dbt models:
   - `staging.stg_coingecko_prices`
   - `analytics.fct_latest_coin_prices`
4. It runs dbt tests for quality checks.
5. DAG callbacks log run outcomes into `ops.pipeline_runs`.
6. On failure, `PipelineGuardianAgent` generates an incident report into `ops.incident_reports` and optionally posts to Slack.
7. Streamlit app displays run history, incidents, and latest transformed data.
8. Grafana reads Prometheus health metrics.

## Components

- Airflow: orchestration and scheduling.
- Postgres: raw, staging, analytics, and ops schemas.
- dbt: SQL transformations and tests.
- Agent: deterministic incident triage with actionable recommendations.
- Grafana + Prometheus: service-level observability.
- Streamlit: business-friendly demo view.

## Chaos Engineering

`chaos_injection_pipeline` can inject controlled failures:

- `null_spike`
- `duplicate_row`
- `schema_drift`
- `rollback_schema_drift`

This allows safe MTTR demos and agent validation.
