up:
	docker compose up -d

down:
	docker compose down --remove-orphans

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps

airflow-init:
	docker compose up -d postgres airflow-init

airflow:
	docker compose up -d airflow-webserver airflow-scheduler

dashboard:
	docker compose up -d streamlit-dashboard

validate:
	docker compose exec postgres psql -U pipeline_user -d pipeline_db -c "SELECT count(*) FROM raw.coingecko_prices;"

dbt-run:
	docker compose run --rm airflow-webserver bash -c "cd /opt/airflow/dbt && dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev"

dbt-test:
	docker compose run --rm airflow-webserver bash -c "cd /opt/airflow/dbt && dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev"
