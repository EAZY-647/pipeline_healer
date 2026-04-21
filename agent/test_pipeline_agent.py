from .pipeline_agent import PipelineGuardianAgent, AgentConfig


def get_mock_agent():
    """Returns an agent with a mock config for testing."""
    mock_config = AgentConfig(
        postgres_user="test",
        postgres_password="test",
        postgres_db="test",
        postgres_host="localhost",
    )
    agent = PipelineGuardianAgent(config=mock_config)
    # No need to mock the engine since _detect_root_cause doesn't use it
    return agent


def test_detect_dbt_test_failure():
    """Should detect failures related to dbt tests."""
    agent = get_mock_agent()
    error_text = "Got 1 failure when running dbt test"
    expected = {
        "severity": "medium",
        "cause": "Data quality test failure in dbt.",
        "actions": [
            "Inspect latest rows in raw.coingecko_prices.",
            "Run dbt test manually and inspect failing model.",
            "Backfill or quarantine malformed rows.",
        ],
    }
    assert agent._detect_root_cause(error_text) == expected

    error_text_not_null = "not_null_my_model_id"
    assert agent._detect_root_cause(error_text_not_null) == expected


def test_detect_connectivity_issue():
    """Should detect failures related to network/db connection."""
    agent = get_mock_agent()
    error_text = "could not connect to server: Connection refused"
    expected = {
        "severity": "high",
        "cause": "Database or network connectivity issue.",
        "actions": [
            "Check docker compose ps and container health.",
            "Verify POSTGRES_* env values and DNS resolution.",
            "Retry run after infrastructure recovers.",
        ],
    }
    assert agent._detect_root_cause(error_text) == expected


def test_detect_schema_drift():
    """Should detect failures related to missing tables."""
    agent = get_mock_agent()
    error_text = 'relation "raw.my_table" does not exist'
    expected = {
        "severity": "high",
        "cause": "Expected table/schema missing (possible schema drift).",
        "actions": [
            "Re-run ingestion to recreate raw table if needed.",
            "Check dbt source definitions against actual schema.",
            "Apply migration or hotfix for missing object.",
        ],
    }
    assert agent._detect_root_cause(error_text) == expected


def test_unknown_failure():
    """Should return a default diagnosis for unrecognized errors."""
    agent = get_mock_agent()
    error_text = "An unexpected error occurred: division by zero"
    expected = {
        "severity": "medium",
        "cause": "Unknown failure; requires manual inspection.",
        "actions": [
            "Open Airflow task logs for failing step.",
            "Query ops.pipeline_runs and recent raw data snapshots.",
            "Create a follow-up issue with full traceback.",
        ],
    }
    assert agent._detect_root_cause(error_text) == expected
    assert agent._detect_root_cause(None) == expected
    assert agent._detect_root_cause("") == expected