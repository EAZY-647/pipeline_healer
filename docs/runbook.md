# Runbook

## 1) Start the stack

```powershell
docker compose up -d
```

## 2) Access UIs

- Airflow: http://localhost:8080
- Grafana: http://localhost:3000
- Prometheus: http://localhost:9090
- Streamlit: http://localhost:8501

Airflow credentials:

- username: `admin`
- password: `admin`

## 3) Trigger normal pipeline

In Airflow UI, unpause and trigger `crypto_ingestion_pipeline`.

## 4) Validate tables

```powershell
docker compose exec postgres psql -U pipeline_user -d pipeline_db -c "SELECT count(*) FROM raw.coingecko_prices;"
docker compose exec postgres psql -U pipeline_user -d pipeline_db -c "SELECT count(*) FROM staging.stg_coingecko_prices;"
docker compose exec postgres psql -U pipeline_user -d pipeline_db -c "SELECT * FROM analytics.fct_latest_coin_prices ORDER BY coin_id;"
```

## 5) Simulate failures

Trigger `chaos_injection_pipeline` tasks manually from Airflow UI.

After chaos injection, run `crypto_ingestion_pipeline` again and observe:

- failed run in `ops.pipeline_runs`
- report in `ops.incident_reports`

## 6) Query incident reports

```powershell
docker compose exec postgres psql -U pipeline_user -d pipeline_db -c "SELECT incident_id, severity, summary, generated_at_utc FROM ops.incident_reports ORDER BY id DESC LIMIT 10;"
```

## 7) Common recovery

- If schema drift was injected, run task `rollback_schema_drift`.
- Re-run `crypto_ingestion_pipeline`.
- Confirm run status returns to success.
