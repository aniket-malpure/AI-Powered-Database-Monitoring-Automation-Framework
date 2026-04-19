"""
24x7 Multi-Database Health Monitoring Engine
Polls PostgreSQL, Snowflake, and SQL Server on configurable intervals.
Detects connectivity failures, performance degradation, and resource exhaustion.
Feeds data to the alert manager and dashboard.
"""

import logging
import os
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

import yaml
from dotenv import load_dotenv

load_dotenv("config/.env")

logger = logging.getLogger(__name__)


# ─── Data Models ─────────────────────────────────────────────────────────────

@dataclass
class HealthMetric:
    db_type: str
    db_name: str
    metric_name: str
    value: float
    unit: str
    status: str          # healthy | warning | critical
    threshold: float
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())


@dataclass
class DatabaseHealth:
    db_type: str
    db_name: str
    is_reachable: bool
    response_time_ms: float
    active_connections: int
    max_connections: int
    connection_pct: float
    slow_queries: int
    longest_query_ms: float
    replication_lag_seconds: Optional[float]
    disk_usage_pct: Optional[float]
    status: str          # healthy | degraded | down
    metrics: list[HealthMetric] = field(default_factory=list)
    error: Optional[str] = None
    checked_at: str = field(default_factory=lambda: datetime.utcnow().isoformat())


# ─── Database Connectors ──────────────────────────────────────────────────────

class PostgreSQLChecker:
    """Health checker for PostgreSQL instances."""

    def __init__(self, host: str, port: int, user: str, password: str, db_name: str):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.db_name = db_name

    def check(self) -> DatabaseHealth:
        t0 = time.perf_counter()
        try:
            import psycopg2
            conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                dbname=self.db_name,
                connect_timeout=10,
            )
            response_ms = (time.perf_counter() - t0) * 1000
            cur = conn.cursor()

            # Active connections vs max
            cur.execute("""
                SELECT count(*) AS active,
                       max_conn
                FROM pg_stat_activity,
                     (SELECT setting::int AS max_conn FROM pg_settings WHERE name='max_connections') s
                GROUP BY max_conn;
            """)
            row = cur.fetchone()
            active_connections = row[0] if row else 0
            max_connections = row[1] if row else 100
            connection_pct = (active_connections / max_connections) * 100

            # Slow queries (> 5 seconds running)
            cur.execute("""
                SELECT count(*) AS slow_count,
                       COALESCE(MAX(EXTRACT(EPOCH FROM (now() - query_start)) * 1000), 0) AS longest_ms
                FROM pg_stat_activity
                WHERE state = 'active'
                  AND query_start IS NOT NULL
                  AND EXTRACT(EPOCH FROM (now() - query_start)) > 5;
            """)
            slow_row = cur.fetchone()
            slow_queries = slow_row[0] if slow_row else 0
            longest_query_ms = float(slow_row[1]) if slow_row else 0.0

            # Replication lag (if replica)
            replication_lag = None
            try:
                cur.execute("""
                    SELECT EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))
                    WHERE pg_is_in_recovery();
                """)
                lag_row = cur.fetchone()
                if lag_row and lag_row[0] is not None:
                    replication_lag = float(lag_row[0])
            except Exception:
                pass  # Primary instance — no replication lag

            cur.close()
            conn.close()

            # Determine overall status
            status = "healthy"
            if connection_pct > 90 or slow_queries > 10 or longest_query_ms > 30000:
                status = "critical"
            elif connection_pct > 75 or slow_queries > 3 or longest_query_ms > 10000:
                status = "degraded"

            metrics = [
                HealthMetric("postgresql", self.db_name, "connection_pct", connection_pct, "%",
                             "critical" if connection_pct > 90 else "warning" if connection_pct > 75 else "healthy",
                             80.0),
                HealthMetric("postgresql", self.db_name, "slow_queries", slow_queries, "count",
                             "critical" if slow_queries > 10 else "warning" if slow_queries > 3 else "healthy",
                             3.0),
                HealthMetric("postgresql", self.db_name, "response_time_ms", response_ms, "ms",
                             "critical" if response_ms > 500 else "warning" if response_ms > 200 else "healthy",
                             200.0),
            ]

            return DatabaseHealth(
                db_type="postgresql",
                db_name=self.db_name,
                is_reachable=True,
                response_time_ms=response_ms,
                active_connections=active_connections,
                max_connections=max_connections,
                connection_pct=round(connection_pct, 1),
                slow_queries=slow_queries,
                longest_query_ms=longest_query_ms,
                replication_lag_seconds=replication_lag,
                disk_usage_pct=None,
                status=status,
                metrics=metrics,
            )

        except Exception as e:
            response_ms = (time.perf_counter() - t0) * 1000
            logger.error(f"PostgreSQL health check failed [{self.db_name}]: {e}")
            return DatabaseHealth(
                db_type="postgresql", db_name=self.db_name, is_reachable=False,
                response_time_ms=response_ms, active_connections=0, max_connections=0,
                connection_pct=0.0, slow_queries=0, longest_query_ms=0.0,
                replication_lag_seconds=None, disk_usage_pct=None,
                status="down", error=str(e),
            )


class SnowflakeChecker:
    """Health checker for Snowflake instances."""

    def __init__(self, account: str, user: str, password: str, warehouse: str, db_name: str):
        self.account = account
        self.user = user
        self.password = password
        self.warehouse = warehouse
        self.db_name = db_name

    def check(self) -> DatabaseHealth:
        t0 = time.perf_counter()
        try:
            import snowflake.connector
            conn = snowflake.connector.connect(
                account=self.account,
                user=self.user,
                password=self.password,
                warehouse=self.warehouse,
                database=self.db_name,
                login_timeout=15,
            )
            response_ms = (time.perf_counter() - t0) * 1000
            cur = conn.cursor()

            # Active queries and warehouse load
            cur.execute("""
                SELECT COUNT(*) AS active_queries,
                       MAX(TIMESTAMPDIFF('MILLISECONDS', START_TIME, CURRENT_TIMESTAMP())) AS longest_ms
                FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_WAREHOUSE(
                    WAREHOUSE_NAME => CURRENT_WAREHOUSE(),
                    END_TIME_RANGE_START => DATEADD('MINUTE', -5, CURRENT_TIMESTAMP())
                ))
                WHERE EXECUTION_STATUS = 'RUNNING';
            """)
            row = cur.fetchone()
            active_queries = int(row[0]) if row else 0
            longest_ms = float(row[1]) if row and row[1] else 0.0

            # Warehouse credit usage (last hour)
            cur.execute("""
                SELECT CREDITS_USED_COMPUTE
                FROM TABLE(INFORMATION_SCHEMA.WAREHOUSE_METERING_HISTORY(
                    DATE_RANGE_START => DATEADD('HOUR', -1, CURRENT_TIMESTAMP())
                ))
                ORDER BY START_TIME DESC LIMIT 1;
            """)
            credit_row = cur.fetchone()
            credit_usage = float(credit_row[0]) if credit_row else 0.0

            cur.close()
            conn.close()

            status = "healthy"
            if longest_ms > 60000 or active_queries > 50:
                status = "critical"
            elif longest_ms > 20000 or active_queries > 20:
                status = "degraded"

            metrics = [
                HealthMetric("snowflake", self.db_name, "active_queries", active_queries, "count",
                             "critical" if active_queries > 50 else "warning" if active_queries > 20 else "healthy",
                             20.0),
                HealthMetric("snowflake", self.db_name, "credit_usage_1h", credit_usage, "credits",
                             "warning" if credit_usage > 10 else "healthy", 10.0),
                HealthMetric("snowflake", self.db_name, "response_time_ms", response_ms, "ms",
                             "warning" if response_ms > 3000 else "healthy", 3000.0),
            ]

            return DatabaseHealth(
                db_type="snowflake",
                db_name=self.db_name,
                is_reachable=True,
                response_time_ms=response_ms,
                active_connections=active_queries,
                max_connections=100,
                connection_pct=active_queries,
                slow_queries=0,
                longest_query_ms=longest_ms,
                replication_lag_seconds=None,
                disk_usage_pct=None,
                status=status,
                metrics=metrics,
            )

        except Exception as e:
            response_ms = (time.perf_counter() - t0) * 1000
            logger.error(f"Snowflake health check failed [{self.db_name}]: {e}")
            return DatabaseHealth(
                db_type="snowflake", db_name=self.db_name, is_reachable=False,
                response_time_ms=response_ms, active_connections=0, max_connections=0,
                connection_pct=0.0, slow_queries=0, longest_query_ms=0.0,
                replication_lag_seconds=None, disk_usage_pct=None,
                status="down", error=str(e),
            )


class MSSQLChecker:
    """Health checker for Microsoft SQL Server instances."""

    def __init__(self, host: str, port: int, user: str, password: str, db_name: str):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.db_name = db_name

    def check(self) -> DatabaseHealth:
        t0 = time.perf_counter()
        try:
            import pyodbc
            conn_str = (
                f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={self.host},{self.port};"
                f"DATABASE={self.db_name};"
                f"UID={self.user};PWD={self.password};"
                f"Connection Timeout=10;"
            )
            conn = pyodbc.connect(conn_str)
            response_ms = (time.perf_counter() - t0) * 1000
            cur = conn.cursor()

            # Active connections
            cur.execute("""
                SELECT COUNT(*) as active,
                       (SELECT value_in_use FROM sys.configurations WHERE name = 'max connections') AS max_conn
                FROM sys.dm_exec_sessions WHERE is_user_process = 1;
            """)
            row = cur.fetchone()
            active_connections = int(row[0]) if row else 0
            max_connections = int(row[1]) if row else 32767
            connection_pct = (active_connections / max(max_connections, 1)) * 100

            # Slow / blocking queries
            cur.execute("""
                SELECT COUNT(*) as slow_count,
                       COALESCE(MAX(total_elapsed_time / 1000), 0) as longest_ms
                FROM sys.dm_exec_requests r
                CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t
                WHERE r.status = 'running'
                  AND r.total_elapsed_time > 5000;
            """)
            slow_row = cur.fetchone()
            slow_queries = int(slow_row[0]) if slow_row else 0
            longest_ms = float(slow_row[1]) if slow_row else 0.0

            # AG replication lag (if Always On)
            replication_lag = None
            try:
                cur.execute("""
                    SELECT MAX(secondary_lag_seconds)
                    FROM sys.dm_hadr_database_replica_states
                    WHERE is_local = 0;
                """)
                lag_row = cur.fetchone()
                if lag_row and lag_row[0] is not None:
                    replication_lag = float(lag_row[0])
            except Exception:
                pass

            cur.close()
            conn.close()

            status = "healthy"
            if connection_pct > 90 or slow_queries > 10:
                status = "critical"
            elif connection_pct > 75 or slow_queries > 3:
                status = "degraded"

            metrics = [
                HealthMetric("mssql", self.db_name, "connection_pct", connection_pct, "%",
                             "critical" if connection_pct > 90 else "warning" if connection_pct > 75 else "healthy",
                             80.0),
                HealthMetric("mssql", self.db_name, "slow_queries", slow_queries, "count",
                             "critical" if slow_queries > 10 else "warning" if slow_queries > 3 else "healthy",
                             3.0),
            ]

            return DatabaseHealth(
                db_type="mssql",
                db_name=self.db_name,
                is_reachable=True,
                response_time_ms=response_ms,
                active_connections=active_connections,
                max_connections=max_connections,
                connection_pct=round(connection_pct, 1),
                slow_queries=slow_queries,
                longest_query_ms=longest_ms,
                replication_lag_seconds=replication_lag,
                disk_usage_pct=None,
                status=status,
                metrics=metrics,
            )

        except Exception as e:
            response_ms = (time.perf_counter() - t0) * 1000
            logger.error(f"SQL Server health check failed [{self.db_name}]: {e}")
            return DatabaseHealth(
                db_type="mssql", db_name=self.db_name, is_reachable=False,
                response_time_ms=response_ms, active_connections=0, max_connections=0,
                connection_pct=0.0, slow_queries=0, longest_query_ms=0.0,
                replication_lag_seconds=None, disk_usage_pct=None,
                status="down", error=str(e),
            )


# ─── Health Monitor Orchestrator ─────────────────────────────────────────────

class HealthMonitor:
    """
    Orchestrates 24x7 health polling across all configured database instances.
    Runs each checker in a separate thread for parallel, non-blocking execution.
    Maintains a rolling history window for dashboard and trend analysis.
    """

    def __init__(self, config_path: str = "config/config.yaml"):
        with open(config_path) as f:
            self.config = yaml.safe_load(f)

        self._checkers: list = []
        self._latest_health: dict[str, DatabaseHealth] = {}
        self._history: dict[str, list] = {}
        self._lock = threading.Lock()
        self._running = False
        self._build_checkers()
        logger.info(f"HealthMonitor initialized — {len(self._checkers)} databases configured")

    def _resolve_env(self, value: str) -> str:
        """Expand ${VAR} placeholders from environment variables."""
        if isinstance(value, str) and value.startswith("${") and value.endswith("}"):
            env_key = value[2:-1]
            return os.getenv(env_key, "")
        return value

    def _build_checkers(self):
        db_cfg = self.config.get("databases", {})

        if db_cfg.get("postgresql", {}).get("enabled"):
            cfg = db_cfg["postgresql"]
            for db in cfg.get("databases", []):
                self._checkers.append(
                    PostgreSQLChecker(
                        host=self._resolve_env(cfg["host"]),
                        port=cfg.get("port", 5432),
                        user=self._resolve_env(cfg["user"]),
                        password=self._resolve_env(cfg["password"]),
                        db_name=db["name"],
                    )
                )

        if db_cfg.get("snowflake", {}).get("enabled"):
            cfg = db_cfg["snowflake"]
            for db in cfg.get("databases", []):
                self._checkers.append(
                    SnowflakeChecker(
                        account=self._resolve_env(cfg["account"]),
                        user=self._resolve_env(cfg["user"]),
                        password=self._resolve_env(cfg["password"]),
                        warehouse=self._resolve_env(cfg["warehouse"]),
                        db_name=db["name"],
                    )
                )

        if db_cfg.get("mssql", {}).get("enabled"):
            cfg = db_cfg["mssql"]
            for db in cfg.get("databases", []):
                self._checkers.append(
                    MSSQLChecker(
                        host=self._resolve_env(cfg["host"]),
                        port=cfg.get("port", 1433),
                        user=self._resolve_env(cfg["user"]),
                        password=self._resolve_env(cfg["password"]),
                        db_name=db["name"],
                    )
                )

    def _run_single_check(self, checker) -> DatabaseHealth:
        key = f"{checker.__class__.__name__}/{checker.db_name}"
        try:
            health = checker.check()
            with self._lock:
                self._latest_health[key] = health
                if key not in self._history:
                    self._history[key] = []
                self._history[key].append(health)
                # Keep last 24 hours of history (at 30s intervals = 2880 entries)
                if len(self._history[key]) > 2880:
                    self._history[key] = self._history[key][-2880:]

            log_fn = logger.warning if health.status == "degraded" else (
                logger.error if health.status == "down" else logger.debug
            )
            log_fn(
                f"[{health.db_type}/{health.db_name}] status={health.status} "
                f"response={health.response_time_ms:.0f}ms connections={health.active_connections}"
            )
            return health
        except Exception as e:
            logger.error(f"Checker error for {key}: {e}")

    def run_once(self) -> list[DatabaseHealth]:
        """Run a single round of health checks across all configured databases."""
        threads = []
        results = []

        for checker in self._checkers:
            t = threading.Thread(target=self._run_single_check, args=(checker,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=30)

        with self._lock:
            results = list(self._latest_health.values())
        return results

    def run_forever(self, interval_seconds: int = 30):
        """Start continuous 24x7 polling loop. Blocks until stopped."""
        self._running = True
        logger.info(f"Starting 24x7 health monitoring — interval={interval_seconds}s")
        while self._running:
            self.run_once()
            time.sleep(interval_seconds)

    def stop(self):
        self._running = False
        logger.info("Health monitor stopped")

    def get_latest(self) -> dict[str, dict]:
        """Return latest health snapshots — used by dashboard and alert manager."""
        with self._lock:
            return {
                k: {
                    "db_type": v.db_type,
                    "db_name": v.db_name,
                    "status": v.status,
                    "is_reachable": v.is_reachable,
                    "response_time_ms": v.response_time_ms,
                    "active_connections": v.active_connections,
                    "connection_pct": v.connection_pct,
                    "slow_queries": v.slow_queries,
                    "longest_query_ms": v.longest_query_ms,
                    "replication_lag_seconds": v.replication_lag_seconds,
                    "error": v.error,
                    "checked_at": v.checked_at,
                    "metrics": [
                        {
                            "name": m.metric_name,
                            "value": m.value,
                            "unit": m.unit,
                            "status": m.status,
                        }
                        for m in v.metrics
                    ],
                }
                for k, v in self._latest_health.items()
            }

    def get_summary(self) -> dict:
        with self._lock:
            healths = list(self._latest_health.values())
        total = len(healths)
        healthy = sum(1 for h in healths if h.status == "healthy")
        degraded = sum(1 for h in healths if h.status == "degraded")
        down = sum(1 for h in healths if h.status == "down")
        return {
            "total_databases": total,
            "healthy": healthy,
            "degraded": degraded,
            "down": down,
            "overall_status": "critical" if down > 0 else "degraded" if degraded > 0 else "healthy",
            "as_of": datetime.utcnow().isoformat(),
        }


# ─── CLI Entry Point ─────────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    monitor = HealthMonitor()
    try:
        poll_interval = monitor.config["monitoring"]["poll_interval_seconds"]
        monitor.run_forever(interval_seconds=poll_interval)
    except KeyboardInterrupt:
        monitor.stop()
        print("\nMonitor stopped.")
