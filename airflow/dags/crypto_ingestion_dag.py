import json
import os
from datetime import datetime, timedelta
from urllib.parse import urlencode
from urllib.request import urlopen

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text

from agent.pipeline_agent import build_agent_from_env

DBT_BIN = "/home/airflow/.local/bin/dbt"


def _fetch_market_data(**context):
	"""
	Pull a small list of coin prices from CoinGecko's free public API.

	We keep this intentionally small and explicit for learning:
	- bitcoin
	- ethereum
	- solana
	"""
	base_url = "https://api.coingecko.com/api/v3/coins/markets"
	query = urlencode(
		{
			"vs_currency": "usd",
			"ids": "bitcoin,ethereum,solana",
			"order": "market_cap_desc",
			"per_page": 3,
			"page": 1,
			"sparkline": "false",
		}
	)
	url = f"{base_url}?{query}"

	with urlopen(url, timeout=30) as response:
		payload = json.loads(response.read().decode("utf-8"))

	if not payload:
		raise AirflowFailException("CoinGecko returned no data.")

	rows = []
	fetched_at = pendulum.now("UTC")
	for coin in payload:
		rows.append(
			{
				"coin_id": coin["id"],
				"symbol": coin["symbol"],
				"name": coin["name"],
				"current_price": float(coin["current_price"]),
				"market_cap": int(coin.get("market_cap") or 0),
				"fetched_at": fetched_at.to_datetime_string(),
			}
		)

	context["ti"].xcom_push(key="market_rows", value=rows)


def _validate_rows(**context):
	"""
	Basic quality checks before writing to the database.
	"""
	rows = context["ti"].xcom_pull(task_ids="fetch_market_data", key="market_rows")
	if not rows:
		raise AirflowFailException("No rows to validate.")

	for row in rows:
		if row["current_price"] <= 0:
			raise AirflowFailException(
				f"Invalid price for {row['coin_id']}: {row['current_price']}"
			)

	context["ti"].xcom_push(key="validated_rows", value=rows)


def _load_rows_to_postgres(**context):
	"""
	Create target schema/table if needed, then insert rows.
	"""
	rows = context["ti"].xcom_pull(task_ids="validate_rows", key="validated_rows")
	if not rows:
		raise AirflowFailException("No validated rows available for loading.")

	user = os.getenv("POSTGRES_USER", "pipeline_user")
	password = os.getenv("POSTGRES_PASSWORD", "pipeline_pass")
	db_name = os.getenv("POSTGRES_DB", "pipeline_db")

	conn_str = f"postgresql+psycopg2://{user}:{password}@postgres:5432/{db_name}"
	engine = create_engine(conn_str)

	create_schema_sql = "CREATE SCHEMA IF NOT EXISTS raw;"
	create_table_sql = """
	CREATE TABLE IF NOT EXISTS raw.coingecko_prices (
		id BIGSERIAL PRIMARY KEY,
		coin_id TEXT NOT NULL,
		symbol TEXT NOT NULL,
		name TEXT NOT NULL,
		current_price NUMERIC(18, 6) NOT NULL,
		market_cap BIGINT NOT NULL,
		fetched_at TIMESTAMP NOT NULL,
		inserted_at TIMESTAMP NOT NULL DEFAULT NOW()
	);
	"""
	insert_sql = text(
		"""
		INSERT INTO raw.coingecko_prices
			(coin_id, symbol, name, current_price, market_cap, fetched_at)
		VALUES
			(:coin_id, :symbol, :name, :current_price, :market_cap, :fetched_at)
		"""
	)

	with engine.begin() as conn:
		conn.execute(text(create_schema_sql))
		conn.execute(text(create_table_sql))
		conn.execute(insert_sql, rows)


def _ensure_ops_tables(engine):
	create_schema = text("CREATE SCHEMA IF NOT EXISTS ops;")
	create_table_runs = text(
		"""
		CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
			id BIGSERIAL PRIMARY KEY,
			dag_id TEXT NOT NULL,
			run_id TEXT NOT NULL,
			status TEXT NOT NULL,
			error_message TEXT,
			started_at TIMESTAMP,
			finished_at TIMESTAMP,
			duration_seconds NUMERIC(18, 3),
			inserted_at TIMESTAMP NOT NULL DEFAULT NOW()
		);
		"""
	)
	with engine.begin() as conn:
		conn.execute(create_schema)
		conn.execute(create_table_runs)


def _build_engine_from_env():
	user = os.getenv("POSTGRES_USER", "pipeline_user")
	password = os.getenv("POSTGRES_PASSWORD", "pipeline_pass")
	db_name = os.getenv("POSTGRES_DB", "pipeline_db")
	conn_str = f"postgresql+psycopg2://{user}:{password}@postgres:5432/{db_name}"
	return create_engine(conn_str)


def _on_dag_success(context):
	engine = _build_engine_from_env()
	_ensure_ops_tables(engine)

	dag_run = context.get("dag_run")
	if dag_run is None:
		return

	started_at = dag_run.start_date
	finished_at = datetime.utcnow()
	duration_seconds = None
	if started_at:
		duration_seconds = (finished_at - started_at.replace(tzinfo=None)).total_seconds()

	insert_sql = text(
		"""
		INSERT INTO ops.pipeline_runs
			(dag_id, run_id, status, error_message, started_at, finished_at, duration_seconds)
		VALUES
			(:dag_id, :run_id, :status, :error_message, :started_at, :finished_at, :duration_seconds)
		"""
	)
	with engine.begin() as conn:
		conn.execute(
			insert_sql,
			{
				"dag_id": context["dag"].dag_id,
				"run_id": dag_run.run_id,
				"status": "success",
				"error_message": None,
				"started_at": started_at,
				"finished_at": finished_at,
				"duration_seconds": duration_seconds,
			},
		)


def _on_dag_failure(context):
	engine = _build_engine_from_env()
	_ensure_ops_tables(engine)

	dag_run = context.get("dag_run")
	if dag_run is None:
		return

	started_at = dag_run.start_date
	finished_at = datetime.utcnow()
	duration_seconds = None
	if started_at:
		duration_seconds = (finished_at - started_at.replace(tzinfo=None)).total_seconds()

	exc = context.get("exception")
	error_message = str(exc) if exc else "Unknown error"

	insert_sql = text(
		"""
		INSERT INTO ops.pipeline_runs
			(dag_id, run_id, status, error_message, started_at, finished_at, duration_seconds)
		VALUES
			(:dag_id, :run_id, :status, :error_message, :started_at, :finished_at, :duration_seconds)
		"""
	)
	with engine.begin() as conn:
		conn.execute(
			insert_sql,
			{
				"dag_id": context["dag"].dag_id,
				"run_id": dag_run.run_id,
				"status": "failed",
				"error_message": error_message,
				"started_at": started_at,
				"finished_at": finished_at,
				"duration_seconds": duration_seconds,
			},
		)

	agent = build_agent_from_env()
	agent.generate_report(
		dag_id=context["dag"].dag_id,
		run_id=dag_run.run_id,
		error_message=error_message,
	)


with DAG(
	dag_id="crypto_ingestion_pipeline",
	description="Beginner DAG: ingest CoinGecko prices into Postgres",
	start_date=pendulum.datetime(2026, 4, 1, tz="UTC"),
	schedule="@daily",
	catchup=False,
	on_success_callback=_on_dag_success,
	on_failure_callback=_on_dag_failure,
	default_args={
		"owner": "pipeline-healer",
		"retries": 2,
		"retry_delay": timedelta(minutes=2),
	},
	tags=["beginner", "ingestion", "coingecko"],
) as dag:
	fetch_market_data = PythonOperator(
		task_id="fetch_market_data",
		python_callable=_fetch_market_data,
	)

	validate_rows = PythonOperator(
		task_id="validate_rows",
		python_callable=_validate_rows,
	)

	load_rows_to_postgres = PythonOperator(
		task_id="load_rows_to_postgres",
		python_callable=_load_rows_to_postgres,
	)

	run_dbt_transformations = BashOperator(
		task_id="run_dbt_transformations",
		bash_command=(
			"bash -lc '\n"
			"cd /opt/airflow/dbt && "
			f"{DBT_BIN} run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev\n"
			"'"
		),
		env={
			"POSTGRES_USER": os.getenv("POSTGRES_USER", "pipeline_user"),
			"POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
			"POSTGRES_DB": os.getenv("POSTGRES_DB", "pipeline_db"),
			"POSTGRES_HOST": "postgres",
			"POSTGRES_PORT": "5432",
		},
	)

	run_dbt_tests = BashOperator(
		task_id="run_dbt_tests",
		bash_command=(
			"bash -lc '\n"
			"cd /opt/airflow/dbt && "
			f"{DBT_BIN} test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev\n"
			"'"
		),
		env={
			"POSTGRES_USER": os.getenv("POSTGRES_USER", "pipeline_user"),
			"POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
			"POSTGRES_DB": os.getenv("POSTGRES_DB", "pipeline_db"),
			"POSTGRES_HOST": "postgres",
			"POSTGRES_PORT": "5432",
		},
	)

	fetch_market_data >> validate_rows >> load_rows_to_postgres >> run_dbt_transformations >> run_dbt_tests
