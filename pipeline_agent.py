import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List

import requests
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, text


class IncidentReport(BaseModel):
    incident_id: str = Field(..., description="Unique incident id")
    severity: str = Field(..., description="low | medium | high")
    summary: str
    probable_root_cause: str
    recommended_actions: List[str]
    generated_at_utc: str


@dataclass
class AgentConfig:
    postgres_user: str
    postgres_password: str
    postgres_db: str
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    slack_webhook_url: str = ""


class PipelineGuardianAgent:
    """
    Practical incident triage agent.

    It uses deterministic checks first (works offline), and optionally can be
    extended with LangGraph + LLM routing later.
    """

    def __init__(self, config: AgentConfig):
        self.config = config
        conn_str = (
            f"postgresql+psycopg2://{config.postgres_user}:{config.postgres_password}"
            f"@{config.postgres_host}:{config.postgres_port}/{config.postgres_db}"
        )
        self.engine = create_engine(conn_str)
        self.detection_rules = [
            {
                "match": "any",
                "keywords": ["dbt test", "not_null", "unique"],
                "diagnosis": {
                    "severity": "medium",
                    "cause": "Data quality test failure in dbt.",
                    "actions": [
                        "Inspect latest rows in raw.coingecko_prices.",
                        "Run dbt test manually and inspect failing model.",
                        "Backfill or quarantine malformed rows.",
                    ],
                },
            },
            {
                "match": "any",
                "keywords": ["connection", "timeout", "could not connect"],
                "diagnosis": {
                    "severity": "high",
                    "cause": "Database or network connectivity issue.",
                    "actions": [
                        "Check docker compose ps and container health.",
                        "Verify POSTGRES_* env values and DNS resolution.",
                        "Retry run after infrastructure recovers.",
                    ],
                },
            },
            {
                "match": "all",
                "keywords": ["relation", "does not exist"],
                "diagnosis": {
                    "severity": "high",
                    "cause": "Expected table/schema missing (possible schema drift).",
                    "actions": [
                        "Re-run ingestion to recreate raw table if needed.",
                        "Check dbt source definitions against actual schema.",
                        "Apply migration or hotfix for missing object.",
                    ],
                },
            },
        ]
        self.default_diagnosis = {
            "severity": "medium",
            "cause": "Unknown failure; requires manual inspection.",
            "actions": [
                "Open Airflow task logs for failing step.",
                "Query ops.pipeline_runs and recent raw data snapshots.",
                "Create a follow-up issue with full traceback.",
            ],
        }

    def _recent_pipeline_runs(self, limit: int = 5) -> List[Dict[str, Any]]:
        sql = text(
            """
            SELECT dag_id, run_id, status, error_message, started_at, finished_at
            FROM ops.pipeline_runs
            ORDER BY started_at DESC
            LIMIT :limit
            """
        )
        with self.engine.begin() as conn:
            rows = conn.execute(sql, {"limit": limit}).mappings().all()
        return [dict(r) for r in rows]

    def _detect_root_cause(self, error_text: str) -> Dict[str, Any]:
        e = (error_text or "").lower()
        for rule in self.detection_rules:
            match_type = rule.get("match", "any")
            if match_type == "all":
                if all(kw in e for kw in rule["keywords"]):
                    return rule["diagnosis"]
            else:  # 'any'
                if any(kw in e for kw in rule["keywords"]):
                    return rule["diagnosis"]
        return self.default_diagnosis

    def generate_report(self, dag_id: str, run_id: str, error_message: str) -> IncidentReport:
        diagnosis = self._detect_root_cause(error_message)
        now = datetime.now(timezone.utc).isoformat()
        incident_id = f"{dag_id}:{run_id}:{int(datetime.now(timezone.utc).timestamp())}"

        report = IncidentReport(
            incident_id=incident_id,
            severity=diagnosis["severity"],
            summary=f"Pipeline failure in {dag_id} ({run_id})",
            probable_root_cause=diagnosis["cause"],
            recommended_actions=diagnosis["actions"],
            generated_at_utc=now,
        )
        self._persist_report(dag_id, run_id, error_message, report)
        self._notify_slack(report)
        return report

    def _persist_report(
        self,
        dag_id: str,
        run_id: str,
        error_message: str,
        report: IncidentReport,
    ) -> None:
        create_schema = text("CREATE SCHEMA IF NOT EXISTS ops;")
        create_table = text(
            """
            CREATE TABLE IF NOT EXISTS ops.incident_reports (
                id BIGSERIAL PRIMARY KEY,
                incident_id TEXT NOT NULL,
                dag_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                severity TEXT NOT NULL,
                summary TEXT NOT NULL,
                probable_root_cause TEXT NOT NULL,
                recommended_actions JSONB NOT NULL,
                error_message TEXT,
                generated_at_utc TIMESTAMP NOT NULL,
                inserted_at TIMESTAMP NOT NULL DEFAULT NOW()
            );
            """
        )
        insert_sql = text(
            """
            INSERT INTO ops.incident_reports (
                incident_id, dag_id, run_id, severity, summary,
                probable_root_cause, recommended_actions, error_message, generated_at_utc
            ) VALUES (
                :incident_id, :dag_id, :run_id, :severity, :summary,
                :probable_root_cause, CAST(:recommended_actions AS JSONB), :error_message, :generated_at_utc
            );
            """
        )
        with self.engine.begin() as conn:
            conn.execute(create_schema)
            conn.execute(create_table)
            conn.execute(
                insert_sql,
                {
                    "incident_id": report.incident_id,
                    "dag_id": dag_id,
                    "run_id": run_id,
                    "severity": report.severity,
                    "summary": report.summary,
                    "probable_root_cause": report.probable_root_cause,
                    "recommended_actions": json.dumps(report.recommended_actions),
                    "error_message": error_message,
                    "generated_at_utc": report.generated_at_utc,
                },
            )

    def _notify_slack(self, report: IncidentReport) -> None:
        if not self.config.slack_webhook_url or self.config.slack_webhook_url.startswith("your_"):
            return

        text_block = (
            f"*Pipeline Incident*\n"
            f"- ID: `{report.incident_id}`\n"
            f"- Severity: *{report.severity}*\n"
            f"- Summary: {report.summary}\n"
            f"- Root cause: {report.probable_root_cause}"
        )
        try:
            requests.post(self.config.slack_webhook_url, json={"text": text_block}, timeout=10)
        except requests.RequestException:
            pass


def build_agent_from_env() -> PipelineGuardianAgent:
    return PipelineGuardianAgent(
        AgentConfig(
            postgres_user=os.getenv("POSTGRES_USER", "pipeline_user"),
            postgres_password=os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
            postgres_db=os.getenv("POSTGRES_DB", "pipeline_db"),
            postgres_host=os.getenv("POSTGRES_HOST", "postgres"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            slack_webhook_url=os.getenv("SLACK_WEBHOOK_URL", ""),
        )
    )
