"""
Unit tests for automation/fivetran_monitor.py
Mocks Fivetran API — no live API calls made.
"""

from unittest.mock import MagicMock, patch

import pytest

from automation.fivetran_monitor import (
    ConnectorStatus,
    FivetranClient,
    FivetranMonitor,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

MOCK_CONFIG = {
    "fivetran": {
        "enabled": True,
        "replication_lag_threshold_minutes": 15,
        "check_interval_seconds": 60,
        "auto_restart_enabled": True,
        "max_auto_restarts": 3,
    },
    "databases": {},
    "monitoring": {},
    "alerts": {},
    "llm": {},
}

def make_raw_connector(
    connector_id="conn_001",
    schema="salesforce_prod",
    service="salesforce",
    sync_state="syncing",
    setup_state="connected",
    succeeded_at="2024-10-15T10:00:00Z",
) -> dict:
    return {
        "id": connector_id,
        "schema": schema,
        "service": service,
        "sync_frequency": 60,
        "succeeded_at": succeeded_at,
        "status": {
            "sync_state": sync_state,
            "setup_state": setup_state,
            "tasks": [],
        },
    }


def make_failing_connector(**kwargs) -> dict:
    return make_raw_connector(
        sync_state="broken",
        setup_state="broken",
        succeeded_at="2024-10-14T06:00:00Z",  # 28+ hours ago
        **kwargs
    )


# ── FivetranClient Tests ──────────────────────────────────────────────────────

class TestFivetranClient:

    @patch("automation.fivetran_monitor.requests.Session")
    def test_list_connectors_returns_items(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "data": {"items": [make_raw_connector(), make_raw_connector(connector_id="conn_002")]}
        }
        mock_resp.raise_for_status.return_value = None
        mock_session.get.return_value = mock_resp

        client = FivetranClient("key", "secret")
        connectors = client.list_connectors()

        assert len(connectors) == 2

    @patch("automation.fivetran_monitor.requests.Session")
    def test_trigger_sync_returns_true_on_success(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session
        mock_resp = MagicMock()
        mock_resp.raise_for_status.return_value = None
        mock_session.post.return_value = mock_resp

        client = FivetranClient("key", "secret")
        result = client.trigger_sync("conn_001")

        assert result is True
        mock_session.post.assert_called_once()

    @patch("automation.fivetran_monitor.requests.Session")
    def test_trigger_sync_returns_false_on_error(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session
        mock_session.post.side_effect = Exception("API error")

        client = FivetranClient("key", "secret")
        result = client.trigger_sync("conn_001")

        assert result is False

    @patch("automation.fivetran_monitor.requests.Session")
    def test_unpause_connector(self, mock_session_cls):
        mock_session = MagicMock()
        mock_session_cls.return_value = mock_session
        mock_resp = MagicMock()
        mock_resp.raise_for_status.return_value = None
        mock_session.patch.return_value = mock_resp

        client = FivetranClient("key", "secret")
        result = client.unpause_connector("conn_001")

        assert result is True
        call_kwargs = mock_session.patch.call_args[1]
        assert call_kwargs["json"]["paused"] is False


# ── FivetranMonitor Tests ─────────────────────────────────────────────────────

class TestFivetranMonitor:

    def _make_monitor(self, triage_agent=None, alert_manager=None):
        monitor = FivetranMonitor.__new__(FivetranMonitor)
        monitor.config = MOCK_CONFIG
        monitor.enabled = True
        monitor.lag_threshold_minutes = 15
        monitor.check_interval_seconds = 60
        monitor.auto_restart_enabled = True
        monitor.max_auto_restarts = 3
        monitor.client = MagicMock()
        monitor.triage_agent = triage_agent
        monitor.alert_manager = alert_manager
        monitor._restart_counts = {}
        monitor._recovery_log = []
        return monitor

    def test_parse_healthy_connector(self):
        monitor = self._make_monitor()
        raw = make_raw_connector(sync_state="syncing", setup_state="connected", succeeded_at="2024-10-15T12:00:00Z")

        # Mock lag calculation — connector is fresh (just set succeeded_at to something recent)
        with patch("automation.fivetran_monitor.datetime") as mock_dt:
            mock_dt.utcnow.return_value = __import__("datetime").datetime(2024, 10, 15, 12, 5, 0)
            mock_dt.fromisoformat.side_effect = __import__("datetime").datetime.fromisoformat
            status = monitor._parse_connector(raw)

        assert status.connector_id == raw["id"]
        assert status.is_failing is False
        assert status.sync_state == "syncing"

    def test_parse_broken_connector_is_failing(self):
        monitor = self._make_monitor()
        raw = make_failing_connector()
        status = monitor._parse_connector(raw)

        assert status.is_failing is True
        assert status.sync_state == "broken"
        assert status.setup_state == "broken"

    def test_check_all_calls_client(self):
        monitor = self._make_monitor()
        monitor.client.list_connectors.return_value = [
            make_raw_connector(),
            make_raw_connector(connector_id="conn_002"),
        ]

        statuses = monitor.check_all()

        monitor.client.list_connectors.assert_called_once()
        assert len(statuses) == 2

    def test_auto_restart_triggered_on_failure(self):
        monitor = self._make_monitor()
        monitor.client.trigger_sync.return_value = True

        failing = ConnectorStatus(
            connector_id="conn_001",
            connector_name="salesforce_prod",
            connector_type="salesforce",
            service="salesforce",
            destination_schema="salesforce_prod",
            sync_state="broken",
            sync_frequency_minutes=60,
            last_sync_utc="2024-10-14T06:00:00Z",
            next_sync_utc=None,
            setup_state="broken",
            is_failing=True,
            lag_minutes=1500.0,
            error_code="CONNECTOR_SYNC_FAILED",
            error_message="Internal sync error",
        )

        monitor._handle_connector(failing)

        # Should have attempted restart
        monitor.client.trigger_sync.assert_called_once_with("conn_001")
        assert monitor._restart_counts.get("conn_001", 0) == 1

    def test_max_restarts_respected(self):
        monitor = self._make_monitor()
        monitor.client.trigger_sync.return_value = True
        monitor._restart_counts["conn_001"] = 3  # Already at max

        failing = ConnectorStatus(
            connector_id="conn_001",
            connector_name="salesforce_prod",
            connector_type="salesforce",
            service="salesforce",
            destination_schema="salesforce_prod",
            sync_state="broken",
            sync_frequency_minutes=60,
            last_sync_utc="2024-10-14T06:00:00Z",
            next_sync_utc=None,
            setup_state="broken",
            is_failing=True,
            lag_minutes=1500.0,
        )

        action = monitor._attempt_recovery(failing)

        # Should escalate — not restart
        assert action.action == "escalate"
        assert action.success is False
        monitor.client.trigger_sync.assert_not_called()

    def test_restart_count_reset_on_recovery(self):
        monitor = self._make_monitor()
        monitor._restart_counts["conn_001"] = 2

        healthy = ConnectorStatus(
            connector_id="conn_001",
            connector_name="salesforce_prod",
            connector_type="salesforce",
            service="salesforce",
            destination_schema="salesforce_prod",
            sync_state="syncing",
            sync_frequency_minutes=60,
            last_sync_utc="2024-10-15T12:00:00Z",
            next_sync_utc=None,
            setup_state="connected",
            is_failing=False,
            lag_minutes=2.0,  # Within threshold
        )

        monitor._handle_connector(healthy)

        assert "conn_001" not in monitor._restart_counts

    def test_recovery_log_populated(self):
        monitor = self._make_monitor()
        monitor.client.trigger_sync.return_value = True
        monitor._restart_counts = {}

        failing = ConnectorStatus(
            connector_id="conn_001", connector_name="test_conn", connector_type="postgres",
            service="postgres", destination_schema="test_schema", sync_state="broken",
            sync_frequency_minutes=60, last_sync_utc="2024-10-14T00:00:00Z",
            next_sync_utc=None, setup_state="broken", is_failing=True, lag_minutes=2000.0,
        )

        monitor._handle_connector(failing)

        assert len(monitor._recovery_log) == 1
        assert monitor._recovery_log[0].connector_name == "test_conn"

    def test_get_recovery_log_capped_at_50(self):
        monitor = self._make_monitor()
        from automation.fivetran_monitor import RecoveryAction
        monitor._recovery_log = [
            RecoveryAction(
                connector_id=f"conn_{i}", connector_name=f"conn_{i}",
                action="restart", reason="test", success=True,
            )
            for i in range(100)
        ]

        log = monitor.get_recovery_log()
        assert len(log) == 50  # Capped at last 50

    def test_check_all_returns_empty_on_client_failure(self):
        monitor = self._make_monitor()
        monitor.client.list_connectors.side_effect = Exception("API unreachable")

        statuses = monitor.check_all()
        assert statuses == []
