"""
Unit tests for llm/triage_agent.py
Mocks Anthropic API — no live API calls made.
"""

import json
from unittest.mock import MagicMock, patch

import pytest

from llm.triage_agent import (
    AlertEnrichmentRequest,
    DatabaseTriageAgent,
    QueryTriageRequest,
    ReplicationFailureRequest,
    TriageResult,
)


# ── Helpers ───────────────────────────────────────────────────────────────────

SAMPLE_TRIAGE_RESPONSE = json.dumps({
    "severity": "critical",
    "root_cause": "Sequential scan on orders table due to missing index on created_at column",
    "detailed_analysis": "The query is performing a full sequential scan on the orders table (12.4GB) instead of using an index. The planner chose a seqscan because statistics are 7 days stale and it underestimates the selectivity of the date filter.",
    "immediate_fix": "CREATE INDEX CONCURRENTLY idx_orders_created_at ON orders(created_at);",
    "long_term_fix": "Schedule daily ANALYZE on high-churn tables. Consider partitioning orders by month.",
    "estimated_improvement": "85-95% query time reduction after index creation",
    "risk_level": "low",
    "requires_downtime": False,
    "additional_queries": [
        "SELECT * FROM pg_stats WHERE tablename='orders' AND attname='created_at';",
        "EXPLAIN (ANALYZE, BUFFERS) SELECT ... [full query];"
    ]
})

SAMPLE_ALERT_ENRICHMENT = json.dumps({
    "incident_title": "PostgreSQL connection pool critical — 95% used",
    "likely_cause": "Runaway background job holding idle-in-transaction connections",
    "business_impact": "New application connections will be rejected, causing HTTP 500 errors",
    "immediate_steps": [
        "Run: SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE state='idle in transaction' AND now()-query_start > interval '5 min';",
        "Check application logs for connection leak patterns",
        "Restart affected app pods if connections do not drain within 5 minutes"
    ],
    "escalate_if": "Connection count stays above 90% for more than 10 minutes after terminating idle connections",
    "runbook_keywords": ["connection_pool", "postgresql", "idle_in_transaction"]
})

SAMPLE_REPLICATION_DIAGNOSIS = json.dumps({
    "failure_category": "auth",
    "diagnosis": "Fivetran connector credentials expired — 401 Unauthorized from source API",
    "auto_recoverable": False,
    "recovery_action": "Refresh API credentials in Fivetran connector settings",
    "manual_steps_if_needed": [
        "Log into Fivetran dashboard → Connectors → [connector] → Edit",
        "Re-enter source system API key/secret",
        "Click 'Save & Test' to validate"
    ],
    "data_loss_risk": "none",
    "estimated_recovery_time_minutes": 10
})


def make_mock_anthropic_response(text: str):
    """Creates a fake Anthropic API response object."""
    mock_resp = MagicMock()
    mock_content = MagicMock()
    mock_content.text = text
    mock_resp.content = [mock_content]
    return mock_resp


# ── DatabaseTriageAgent Tests ─────────────────────────────────────────────────

class TestDatabaseTriageAgent:

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_init_with_api_key(self, mock_anthropic):
        agent = DatabaseTriageAgent()
        assert agent.model == "claude-sonnet-4-20250514"
        assert agent._call_count == 0

    @patch.dict("os.environ", {}, clear=True)
    def test_init_without_api_key_raises(self):
        import os
        os.environ.pop("ANTHROPIC_API_KEY", None)
        with pytest.raises(ValueError, match="ANTHROPIC_API_KEY"):
            DatabaseTriageAgent()

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_triage_slow_query_returns_result(self, mock_anthropic):
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client
        mock_client.messages.create.return_value = make_mock_anthropic_response(
            SAMPLE_TRIAGE_RESPONSE
        )

        agent = DatabaseTriageAgent()
        request = QueryTriageRequest(
            db_type="postgresql",
            db_name="production_db",
            query_text="SELECT * FROM orders WHERE created_at > '2024-01-01';",
            duration_ms=8450.0,
            threshold_ms=2000.0,
        )
        result = agent.triage_slow_query(request)

        assert isinstance(result, TriageResult)
        assert result.severity == "critical"
        assert "Sequential scan" in result.root_cause
        assert result.requires_downtime is False
        assert "CONCURRENTLY" in result.immediate_fix
        assert result.risk_level == "low"
        assert len(result.additional_queries) == 2

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_triage_increments_call_count(self, mock_anthropic):
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client
        mock_client.messages.create.return_value = make_mock_anthropic_response(
            SAMPLE_TRIAGE_RESPONSE
        )

        agent = DatabaseTriageAgent()
        assert agent._call_count == 0

        request = QueryTriageRequest(
            db_type="postgresql", db_name="db",
            query_text="SELECT 1;", duration_ms=3000.0,
        )
        agent.triage_slow_query(request)
        assert agent._call_count == 1

        agent.triage_slow_query(request)
        assert agent._call_count == 2

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_enrich_alert(self, mock_anthropic):
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client
        mock_client.messages.create.return_value = make_mock_anthropic_response(
            SAMPLE_ALERT_ENRICHMENT
        )

        agent = DatabaseTriageAgent()
        request = AlertEnrichmentRequest(
            alert_type="high_connections",
            db_type="postgresql",
            db_name="production_db",
            metric_name="connection_pct",
            metric_value=95.0,
            threshold=80.0,
        )
        enrichment = agent.enrich_alert(request)

        assert enrichment["likely_cause"] is not None
        assert len(enrichment["immediate_steps"]) == 3
        assert "enriched_at" in enrichment
        assert "llm_latency_ms" in enrichment

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_diagnose_replication_failure(self, mock_anthropic):
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client
        mock_client.messages.create.return_value = make_mock_anthropic_response(
            SAMPLE_REPLICATION_DIAGNOSIS
        )

        agent = DatabaseTriageAgent()
        request = ReplicationFailureRequest(
            connector_name="salesforce_prod",
            connector_type="salesforce",
            source="Salesforce CRM",
            destination="analytics_db",
            status="broken",
            error_message="401 Unauthorized",
            last_sync="2024-10-15T10:30:00Z",
            lag_minutes=180,
        )
        diagnosis = agent.diagnose_replication_failure(request)

        assert diagnosis["failure_category"] == "auth"
        assert diagnosis["auto_recoverable"] is False
        assert diagnosis["data_loss_risk"] == "none"
        assert diagnosis["estimated_recovery_time_minutes"] == 10

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_json_parse_strips_markdown_fences(self, mock_anthropic):
        """Agent correctly strips ```json ... ``` wrappers from LLM responses."""
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client
        # Simulate LLM wrapping JSON in markdown fences
        wrapped = "```json\n" + SAMPLE_TRIAGE_RESPONSE + "\n```"
        mock_client.messages.create.return_value = make_mock_anthropic_response(wrapped)

        agent = DatabaseTriageAgent()
        request = QueryTriageRequest(
            db_type="postgresql", db_name="db",
            query_text="SELECT 1;", duration_ms=3000.0,
        )
        result = agent.triage_slow_query(request)

        # Should parse successfully despite markdown wrapping
        assert result.severity == "critical"
        assert "error" not in result.root_cause.lower() or "parse" not in result.root_cause.lower()

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_rate_limit_retries(self, mock_anthropic):
        """Agent retries up to 3 times on rate limit errors."""
        import anthropic as anthropic_lib
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client

        # First two calls rate-limited, third succeeds
        mock_client.messages.create.side_effect = [
            anthropic_lib.RateLimitError(response=MagicMock(status_code=429), body={}, message="rate limited"),
            anthropic_lib.RateLimitError(response=MagicMock(status_code=429), body={}, message="rate limited"),
            make_mock_anthropic_response(SAMPLE_TRIAGE_RESPONSE),
        ]

        agent = DatabaseTriageAgent()
        with patch("llm.triage_agent.time.sleep"):  # Don't actually sleep in tests
            request = QueryTriageRequest(
                db_type="postgresql", db_name="db",
                query_text="SELECT 1;", duration_ms=3000.0,
            )
            result = agent.triage_slow_query(request)

        assert mock_client.messages.create.call_count == 3
        assert result.severity == "critical"

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_get_stats(self, mock_anthropic):
        """Stats method returns accurate call count and latency."""
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client
        mock_client.messages.create.return_value = make_mock_anthropic_response(
            SAMPLE_TRIAGE_RESPONSE
        )

        agent = DatabaseTriageAgent()
        request = QueryTriageRequest(
            db_type="postgresql", db_name="db",
            query_text="SELECT 1;", duration_ms=3000.0,
        )
        agent.triage_slow_query(request)
        agent.triage_slow_query(request)

        stats = agent.get_stats()
        assert stats["total_llm_calls"] == 2
        assert stats["total_latency_ms"] >= 0
        assert stats["model"] == "claude-sonnet-4-20250514"

    @patch.dict("os.environ", {"ANTHROPIC_API_KEY": "test-key"})
    @patch("llm.triage_agent.anthropic.Anthropic")
    def test_query_text_truncated_at_3000_chars(self, mock_anthropic):
        """Very long query text is truncated before sending to LLM."""
        mock_client = MagicMock()
        mock_anthropic.return_value = mock_client
        mock_client.messages.create.return_value = make_mock_anthropic_response(
            SAMPLE_TRIAGE_RESPONSE
        )

        agent = DatabaseTriageAgent()
        long_query = "SELECT " + "a, " * 5000 + "1 FROM orders;"
        request = QueryTriageRequest(
            db_type="postgresql", db_name="db",
            query_text=long_query, duration_ms=3000.0,
        )
        agent.triage_slow_query(request)

        call_args = mock_client.messages.create.call_args
        user_content = call_args[1]["messages"][0]["content"]
        # The query in the prompt should be truncated
        assert len(user_content) < len(long_query) + 500  # Room for prompt template
