"""
Database Recovery Handler
Auto-triggers recovery workflows when the health monitor detects failures.
Handles connection pool exhaustion, long-running query termination,
Snowflake warehouse suspension/resume, and replication resync.
"""

import logging
import os
import subprocess
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

import yaml
from dotenv import load_dotenv

load_dotenv("config/.env")

logger = logging.getLogger(__name__)


@dataclass
class RecoveryResult:
    db_type: str
    db_name: str
    action: str
    trigger: str
    success: bool
    message: str
    commands_run: list[str] = field(default_factory=list)
    executed_at: str = field(default_factory=lambda: datetime.utcnow().isoformat())


class DatabaseRecoveryHandler:
    """
    Executes automated recovery procedures for known failure patterns.
    Each recovery method is idempotent — safe to call multiple times.
    All actions are logged for audit trails and post-incident review.
    """

    def __init__(self, config_path: str = "config/config.yaml"):
        with open(config_path) as f:
            self.config = yaml.safe_load(f)
        self._recovery_log: list[RecoveryResult] = []

    def _log_recovery(self, result: RecoveryResult):
        self._recovery_log.append(result)
        log_fn = logger.info if result.success else logger.error
        log_fn(
            f"Recovery [{result.db_type}/{result.db_name}] "
            f"action={result.action} success={result.success} — {result.message}"
        )

    # ─── PostgreSQL Recovery ─────────────────────────────────────────────────

    def pg_terminate_long_queries(
        self, host: str, user: str, password: str, db_name: str,
        threshold_seconds: int = 300
    ) -> RecoveryResult:
        """
        Terminates queries running longer than threshold_seconds.
        Uses pg_terminate_backend — avoids pg_cancel_backend for stuck transactions.
        """
        sql = f"""
            SELECT pg_terminate_backend(pid), query, now() - query_start AS runtime
            FROM pg_stat_activity
            WHERE state = 'active'
              AND query NOT ILIKE '%pg_stat_activity%'
              AND now() - query_start > interval '{threshold_seconds} seconds';
        """
        try:
            import psycopg2
            conn = psycopg2.connect(host=host, user=user, password=password, dbname=db_name)
            cur = conn.cursor()
            cur.execute(sql)
            rows = cur.fetchall()
            conn.commit()
            cur.close()
            conn.close()
            count = len(rows)
            result = RecoveryResult(
                db_type="postgresql", db_name=db_name,
                action="terminate_long_queries", trigger="auto",
                success=True,
                message=f"Terminated {count} queries running > {threshold_seconds}s",
                commands_run=[sql.strip()],
            )
        except Exception as e:
            result = RecoveryResult(
                db_type="postgresql", db_name=db_name,
                action="terminate_long_queries", trigger="auto",
                success=False, message=str(e),
            )
        self._log_recovery(result)
        return result

    def pg_reset_connection_pool(
        self, host: str, user: str, password: str, db_name: str
    ) -> RecoveryResult:
        """
        Terminates all idle connections to free the connection pool.
        Targets only idle/idle in transaction connections, not active ones.
        """
        sql = """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = current_database()
              AND pid <> pg_backend_pid()
              AND state IN ('idle', 'idle in transaction', 'idle in transaction (aborted)');
        """
        try:
            import psycopg2
            conn = psycopg2.connect(host=host, user=user, password=password, dbname=db_name)
            cur = conn.cursor()
            cur.execute(sql)
            rows = cur.fetchall()
            conn.commit()
            cur.close()
            conn.close()
            result = RecoveryResult(
                db_type="postgresql", db_name=db_name,
                action="reset_connection_pool", trigger="auto",
                success=True,
                message=f"Terminated {len(rows)} idle connections",
                commands_run=[sql.strip()],
            )
        except Exception as e:
            result = RecoveryResult(
                db_type="postgresql", db_name=db_name,
                action="reset_connection_pool", trigger="auto",
                success=False, message=str(e),
            )
        self._log_recovery(result)
        return result

    def pg_vacuum_analyze(
        self, host: str, user: str, password: str, db_name: str, table: str
    ) -> RecoveryResult:
        """
        Runs VACUUM ANALYZE on a specific table — refreshes planner statistics.
        Use when LLM triage suggests stale statistics as root cause.
        """
        sql = f"VACUUM ANALYZE {table};"
        try:
            import psycopg2
            conn = psycopg2.connect(
                host=host, user=user, password=password, dbname=db_name,
                options="-c statement_timeout=300000"  # 5 min timeout
            )
            conn.set_isolation_level(0)  # VACUUM requires autocommit
            cur = conn.cursor()
            cur.execute(sql)
            cur.close()
            conn.close()
            result = RecoveryResult(
                db_type="postgresql", db_name=db_name,
                action="vacuum_analyze", trigger="auto",
                success=True,
                message=f"VACUUM ANALYZE completed on {table}",
                commands_run=[sql],
            )
        except Exception as e:
            result = RecoveryResult(
                db_type="postgresql", db_name=db_name,
                action="vacuum_analyze", trigger="auto",
                success=False, message=str(e),
            )
        self._log_recovery(result)
        return result

    # ─── Snowflake Recovery ──────────────────────────────────────────────────

    def snowflake_resize_warehouse(
        self,
        account: str, user: str, password: str,
        warehouse: str, db_name: str, new_size: str = "LARGE"
    ) -> RecoveryResult:
        """
        Scales up a Snowflake warehouse in response to query performance degradation.
        Intended for temporary surge handling — scale back down after load subsides.
        """
        sql = f"ALTER WAREHOUSE {warehouse} SET WAREHOUSE_SIZE = {new_size};"
        try:
            import snowflake.connector
            conn = snowflake.connector.connect(
                account=account, user=user, password=password,
                warehouse=warehouse, database=db_name
            )
            cur = conn.cursor()
            cur.execute(sql)
            cur.close()
            conn.close()
            result = RecoveryResult(
                db_type="snowflake", db_name=db_name,
                action="resize_warehouse", trigger="auto",
                success=True,
                message=f"Warehouse {warehouse} resized to {new_size}",
                commands_run=[sql],
            )
        except Exception as e:
            result = RecoveryResult(
                db_type="snowflake", db_name=db_name,
                action="resize_warehouse", trigger="auto",
                success=False, message=str(e),
            )
        self._log_recovery(result)
        return result

    def snowflake_kill_long_queries(
        self,
        account: str, user: str, password: str,
        warehouse: str, db_name: str,
        threshold_minutes: int = 30
    ) -> RecoveryResult:
        """Cancels all queries running longer than threshold_minutes in Snowflake."""
        sql = f"""
            SELECT SYSTEM$CANCEL_QUERY(QUERY_ID)
            FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_WAREHOUSE(
                WAREHOUSE_NAME => '{warehouse}',
                END_TIME_RANGE_START => DATEADD('MINUTE', -{threshold_minutes}, CURRENT_TIMESTAMP())
            ))
            WHERE EXECUTION_STATUS = 'RUNNING'
              AND TIMESTAMPDIFF('MINUTE', START_TIME, CURRENT_TIMESTAMP()) > {threshold_minutes};
        """
        try:
            import snowflake.connector
            conn = snowflake.connector.connect(
                account=account, user=user, password=password,
                warehouse=warehouse, database=db_name
            )
            cur = conn.cursor()
            cur.execute(sql)
            rows = cur.fetchall()
            cur.close()
            conn.close()
            result = RecoveryResult(
                db_type="snowflake", db_name=db_name,
                action="kill_long_queries", trigger="auto",
                success=True,
                message=f"Cancelled {len(rows)} queries running > {threshold_minutes} minutes",
                commands_run=[sql.strip()],
            )
        except Exception as e:
            result = RecoveryResult(
                db_type="snowflake", db_name=db_name,
                action="kill_long_queries", trigger="auto",
                success=False, message=str(e),
            )
        self._log_recovery(result)
        return result

    # ─── Ansible-Triggered Recovery ──────────────────────────────────────────

    def run_ansible_recovery_playbook(
        self, playbook: str = "ansible/playbooks/database_recovery.yml",
        extra_vars: dict = None
    ) -> RecoveryResult:
        """
        Delegates recovery to Ansible for infrastructure-level actions:
        service restarts, config reloads, failover triggers.
        Requires ansible-playbook in PATH and valid inventory.
        """
        inventory = self.config.get("ansible", {}).get("inventory_file", "ansible/inventory/hosts.ini")
        vault_pass = os.getenv("ANSIBLE_VAULT_PASSWORD_FILE", "")

        cmd = ["ansible-playbook", playbook, "-i", inventory]
        if vault_pass:
            cmd += ["--vault-password-file", vault_pass]
        if extra_vars:
            for k, v in extra_vars.items():
                cmd += ["-e", f"{k}={v}"]

        try:
            proc = subprocess.run(
                cmd, capture_output=True, text=True, timeout=300
            )
            success = proc.returncode == 0
            result = RecoveryResult(
                db_type="ansible", db_name=extra_vars.get("db_name", "unknown"),
                action="ansible_playbook", trigger="auto",
                success=success,
                message=proc.stdout[-500:] if success else proc.stderr[-500:],
                commands_run=[" ".join(cmd)],
            )
        except subprocess.TimeoutExpired:
            result = RecoveryResult(
                db_type="ansible", db_name="unknown",
                action="ansible_playbook", trigger="auto",
                success=False, message="Playbook timed out after 300 seconds",
                commands_run=[" ".join(cmd)],
            )
        except Exception as e:
            result = RecoveryResult(
                db_type="ansible", db_name="unknown",
                action="ansible_playbook", trigger="auto",
                success=False, message=str(e),
            )
        self._log_recovery(result)
        return result

    def get_recovery_log(self) -> list[dict]:
        return [
            {
                "db_type": r.db_type,
                "db_name": r.db_name,
                "action": r.action,
                "success": r.success,
                "message": r.message,
                "executed_at": r.executed_at,
            }
            for r in self._recovery_log[-100:]
        ]
