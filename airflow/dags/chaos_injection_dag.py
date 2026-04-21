import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="chaos_injection_pipeline",
    description="Manual DAG to inject controlled failures for demo",
    start_date=pendulum.datetime(2026, 4, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "pipeline-healer",
        "retries": 0,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["chaos", "demo"],
) as dag:
    inject_null_spike = BashOperator(
        task_id="inject_null_spike",
        bash_command="python /opt/airflow/agent/tools/chaos_inject.py null_spike",
        env={
            "POSTGRES_USER": os.getenv("POSTGRES_USER", "pipeline_user"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
            "POSTGRES_DB": os.getenv("POSTGRES_DB", "pipeline_db"),
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
        },
    )

    inject_duplicate_row = BashOperator(
        task_id="inject_duplicate_row",
        bash_command="python /opt/airflow/agent/tools/chaos_inject.py duplicate_row",
        env={
            "POSTGRES_USER": os.getenv("POSTGRES_USER", "pipeline_user"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
            "POSTGRES_DB": os.getenv("POSTGRES_DB", "pipeline_db"),
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
        },
    )

    inject_schema_drift = BashOperator(
        task_id="inject_schema_drift",
        bash_command="python /opt/airflow/agent/tools/chaos_inject.py schema_drift",
        env={
            "POSTGRES_USER": os.getenv("POSTGRES_USER", "pipeline_user"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
            "POSTGRES_DB": os.getenv("POSTGRES_DB", "pipeline_db"),
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
        },
    )

    rollback_schema_drift = BashOperator(
        task_id="rollback_schema_drift",
        bash_command="python /opt/airflow/agent/tools/chaos_inject.py rollback_schema_drift",
        env={
            "POSTGRES_USER": os.getenv("POSTGRES_USER", "pipeline_user"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
            "POSTGRES_DB": os.getenv("POSTGRES_DB", "pipeline_db"),
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
        },
    )

    inject_null_spike >> inject_duplicate_row
