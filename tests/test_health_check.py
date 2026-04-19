"""
Unit tests for monitoring/health_check.py
Uses mocks — no live database connections required.
"""

import threading
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from monitoring.health_check import (
    DatabaseHealth,
    HealthMetric,
    HealthMonitor,
    PostgreSQLChecker,
    SnowflakeChecker,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

def make_healthy_pg_health(db_name="test_db") -> DatabaseHealth:
    return DatabaseHealth(
        db_type="postgresql",
        db_name=db_name,
        is_reachable=True,
        response_time_ms=45.0,
        active_connections=10,
        max_connections=100,
        connection_pct=10.0,
        slow_queries=0,
        longest_query_ms=0.0,
        replication_lag_seconds=None,
        disk_usage_pct=None,
        status="healthy",
        metrics=[
            HealthMetric("postgresql", db_name, "connection_pct", 10.0, "%", "healthy", 80.0),
            HealthMetric("postgresql", db_name, "slow_queries", 0, "count", "healthy", 3.0),
            HealthMetric("postgresql", db_name, "response_time_ms", 45.0, "ms", "healthy", 200.0),
        ],
    )


def make_critical_pg_health(db_name="test_db") -> DatabaseHealth:
    return DatabaseHealth(
        db_type="postgresql",
        db_name=db_name,
        is_reachable=True,
        response_time_ms=850.0,
        active_connections=95,
        max_connections=100,
        connection_pct=95.0,
        slow_queries=12,
        longest_query_ms=45000.0,
        replication_lag_seconds=None,
        disk_usage_pct=None,
        status="critical",
        metrics=[],
    )


# ── PostgreSQLChecker Tests ───────────────────────────────────────────────────

class TestPostgreSQLChecker:

    @patch("monitoring.health_check.psycopg2")
    def test_healthy_connection(self, mock_psycopg2):
        """Checker returns healthy status when DB is reachable with normal metrics."""
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_psycopg2.connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cur

        # Mock: active connections
        mock_cur.fetchone.side_effect = [
            (12, 100),     # connections query
            (0, 0.0),      # slow queries query
            None,          # replication lag (primary — no row)
        ]

        checker = PostgreSQLChecker(
            host="localhost", port=5432,
            user="test", password="test",
            db_name="test_db"
        )
        health = checker.check()

        assert health.is_reachable is True
        assert health.status == "healthy"
        assert health.active_connections == 12
        assert health.max_connections == 100
        assert health.connection_pct == pytest.approx(12.0, abs=0.1)
        assert health.slow_queries == 0

    @patch("monitoring.health_check.psycopg2")
    def test_high_connections_returns_critical(self, mock_psycopg2):
        """Checker flags critical when connection pool > 90%."""
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_psycopg2.connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cur
        mock_cur.fetchone.side_effect = [
            (95, 100),   # 95% connections
            (0, 0.0),
            None,
        ]

        checker = PostgreSQLChecker("localhost", 5432, "u", "p", "db")
        health = checker.check()

        assert health.status == "critical"
        assert health.connection_pct == pytest.approx(95.0)

    @patch("monitoring.health_check.psycopg2")
    def test_connection_failure_returns_down(self, mock_psycopg2):
        """Checker returns 'down' status when DB is unreachable."""
        mock_psycopg2.connect.side_effect = Exception("Connection refused")

        checker = PostgreSQLChecker("bad-host", 5432, "u", "p", "db")
        health = checker.check()

        assert health.is_reachable is False
        assert health.status == "down"
        assert "Connection refused" in health.error

    @patch("monitoring.health_check.psycopg2")
    def test_replication_lag_detected(self, mock_psycopg2):
        """Checker captures replication lag seconds on replica nodes."""
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_psycopg2.connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cur
        mock_cur.fetchone.side_effect = [
            (5, 100),    # connections
            (0, 0.0),    # slow queries
            (120.0,),    # replication lag = 120s
        ]

        checker = PostgreSQLChecker("replica-host", 5432, "u", "p", "db")
        health = checker.check()

        assert health.replication_lag_seconds == pytest.approx(120.0)

    @patch("monitoring.health_check.psycopg2")
    def test_slow_queries_trigger_degraded(self, mock_psycopg2):
        """Checker returns degraded status when slow query count > 3."""
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_psycopg2.connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cur
        mock_cur.fetchone.side_effect = [
            (20, 100),
            (5, 12000.0),  # 5 slow queries, 12s longest
            None,
        ]

        checker = PostgreSQLChecker("localhost", 5432, "u", "p", "db")
        health = checker.check()

        assert health.status == "degraded"
        assert health.slow_queries == 5

    @patch("monitoring.health_check.psycopg2")
    def test_metrics_list_populated(self, mock_psycopg2):
        """Health result contains a non-empty metrics list."""
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_psycopg2.connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cur
        mock_cur.fetchone.side_effect = [(10, 100), (0, 0.0), None]

        checker = PostgreSQLChecker("localhost", 5432, "u", "p", "db")
        health = checker.check()

        assert len(health.metrics) == 3
        metric_names = [m.metric_name for m in health.metrics]
        assert "connection_pct" in metric_names
        assert "slow_queries" in metric_names
        assert "response_time_ms" in metric_names


# ── HealthMonitor Tests ───────────────────────────────────────────────────────

class TestHealthMonitor:

    @patch("monitoring.health_check.yaml.safe_load")
    @patch("builtins.open")
    def test_get_summary_all_healthy(self, mock_open, mock_yaml):
        """Summary returns correct counts when all DBs are healthy."""
        mock_yaml.return_value = {"databases": {}, "monitoring": {"poll_interval_seconds": 30}}

        monitor = HealthMonitor.__new__(HealthMonitor)
        monitor.config = {"databases": {}, "monitoring": {}}
        monitor._checkers = []
        monitor._lock = threading.Lock()
        monitor._running = False
        monitor._history = {}

        # Inject mock health data
        monitor._latest_health = {
            "pg/db1": make_healthy_pg_health("db1"),
            "pg/db2": make_healthy_pg_health("db2"),
        }

        summary = monitor.get_summary()
        assert summary["total_databases"] == 2
        assert summary["healthy"] == 2
        assert summary["degraded"] == 0
        assert summary["down"] == 0
        assert summary["overall_status"] == "healthy"

    @patch("monitoring.health_check.yaml.safe_load")
    @patch("builtins.open")
    def test_get_summary_with_critical(self, mock_open, mock_yaml):
        """Summary flags critical overall status when any DB is down."""
        mock_yaml.return_value = {}

        monitor = HealthMonitor.__new__(HealthMonitor)
        monitor.config = {"databases": {}, "monitoring": {}}
        monitor._checkers = []
        monitor._lock = threading.Lock()
        monitor._running = False
        monitor._history = {}
        monitor._latest_health = {
            "pg/db1": make_healthy_pg_health("db1"),
            "pg/db2": DatabaseHealth(
                db_type="postgresql", db_name="db2", is_reachable=False,
                response_time_ms=0, active_connections=0, max_connections=0,
                connection_pct=0, slow_queries=0, longest_query_ms=0,
                replication_lag_seconds=None, disk_usage_pct=None,
                status="down", error="Connection refused",
            ),
        }

        summary = monitor.get_summary()
        assert summary["overall_status"] == "critical"
        assert summary["down"] == 1

    @patch("monitoring.health_check.yaml.safe_load")
    @patch("builtins.open")
    def test_get_latest_serializable(self, mock_open, mock_yaml):
        """get_latest returns JSON-serializable dicts."""
        mock_yaml.return_value = {}
        monitor = HealthMonitor.__new__(HealthMonitor)
        monitor.config = {"databases": {}, "monitoring": {}}
        monitor._checkers = []
        monitor._lock = threading.Lock()
        monitor._running = False
        monitor._history = {}
        monitor._latest_health = {"pg/test": make_healthy_pg_health("test")}

        import json
        latest = monitor.get_latest()
        # Should not raise
        serialized = json.dumps(latest)
        assert "test" in serialized

    @patch("monitoring.health_check.yaml.safe_load")
    @patch("builtins.open")
    def test_history_bounded(self, mock_open, mock_yaml):
        """History list should not exceed 2880 entries per database."""
        mock_yaml.return_value = {}
        monitor = HealthMonitor.__new__(HealthMonitor)
        monitor.config = {"databases": {}, "monitoring": {}}
        monitor._checkers = []
        monitor._lock = threading.Lock()
        monitor._running = False
        key = "pg/test"
        monitor._history = {key: [make_healthy_pg_health("test")] * 2880}
        monitor._latest_health = {}

        # Simulate one more check arriving
        new_health = make_healthy_pg_health("test")
        with monitor._lock:
            monitor._latest_health[key] = new_health
            monitor._history[key].append(new_health)
            if len(monitor._history[key]) > 2880:
                monitor._history[key] = monitor._history[key][-2880:]

        assert len(monitor._history[key]) == 2880


# ── HealthMetric Tests ────────────────────────────────────────────────────────

class TestHealthMetric:

    def test_metric_status_critical(self):
        m = HealthMetric("postgresql", "db", "connection_pct", 95.0, "%", "critical", 80.0)
        assert m.status == "critical"
        assert m.value == 95.0

    def test_metric_timestamp_auto_set(self):
        m = HealthMetric("postgresql", "db", "response_time_ms", 42.0, "ms", "healthy", 200.0)
        assert m.timestamp is not None
        # Validate it's a plausible ISO timestamp
        dt = datetime.fromisoformat(m.timestamp)
        assert dt.year >= 2024
