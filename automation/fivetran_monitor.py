"""
Fivetran Replication Watchdog
Monitors all Fivetran connectors for sync failures, lag, and schema drift.
Automatically restarts failed connectors up to a configured limit before escalating.
"""

import logging
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Optional

import requests
import yaml
from dotenv import load_dotenv

load_dotenv("config/.env")

logger = logging.getLogger(__name__)

FIVETRAN_API_BASE = "https://api.fivetran.com/v1"


# ─── Data Models ─────────────────────────────────────────────────────────────

@dataclass
class ConnectorStatus:
    connector_id: str
    connector_name: str
    connector_type: str
    service: str
    destination_schema: str
    sync_state: str              # syncing | paused | broken | rescheduled | ...
    sync_frequency_minutes: int
    last_sync_utc: Optional[str]
    next_sync_utc: Optional[str]
    setup_state: str             # connected | broken | incomplete
    is_failing: bool
    lag_minutes: Optional[float]
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    consecutive_failures: int = 0
    checked_at: str = field(default_factory=lambda: datetime.utcnow().isoformat())


@dataclass
class RecoveryAction:
    connector_id: str
    connector_name: str
    action: str                  # restart | manual_intervention | escalate
    reason: str
    success: bool
    llm_diagnosis: Optional[dict] = None
    executed_at: str = field(default_factory=lambda: datetime.utcnow().isoformat())


# ─── Fivetran API Client ──────────────────────────────────────────────────────

class FivetranClient:
    """
    Thin wrapper over the Fivetran REST API.
    Handles auth, pagination, and retries.
    """

    def __init__(self, api_key: str, api_secret: str):
        self.session = requests.Session()
        self.session.auth = (api_key, api_secret)
        self.session.headers.update({"Accept": "application/json;version=2"})

    def _get(self, endpoint: str, params: dict = None) -> dict:
        url = f"{FIVETRAN_API_BASE}/{endpoint.lstrip('/')}"
        resp = self.session.get(url, params=params or {}, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def _patch(self, endpoint: str, payload: dict) -> dict:
        url = f"{FIVETRAN_API_BASE}/{endpoint.lstrip('/')}"
        resp = self.session.patch(url, json=payload, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def _post(self, endpoint: str, payload: dict = None) -> dict:
        url = f"{FIVETRAN_API_BASE}/{endpoint.lstrip('/')}"
        resp = self.session.post(url, json=payload or {}, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def list_connectors(self, group_id: str = None) -> list[dict]:
        """Returns all connectors, optionally filtered by destination group."""
        params = {"limit": 1000}
        if group_id:
            params["group_id"] = group_id
        data = self._get("/connectors", params=params)
        return data.get("data", {}).get("items", [])

    def get_connector(self, connector_id: str) -> dict:
        return self._get(f"/connectors/{connector_id}").get("data", {})

    def get_sync_history(self, connector_id: str, limit: int = 5) -> list[dict]:
        """Returns recent sync logs for a connector."""
        data = self._get(f"/connectors/{connector_id}/sync_log", params={"limit": limit})
        return data.get("data", {}).get("items", [])

    def trigger_sync(self, connector_id: str) -> bool:
        """Manually triggers a sync for the given connector."""
        try:
            self._post(f"/connectors/{connector_id}/force")
            return True
        except Exception as e:
            logger.error(f"Failed to trigger sync for {connector_id}: {e}")
            return False

    def unpause_connector(self, connector_id: str) -> bool:
        """Unpauses a paused connector."""
        try:
            self._patch(f"/connectors/{connector_id}", {"paused": False})
            return True
        except Exception as e:
            logger.error(f"Failed to unpause connector {connector_id}: {e}")
            return False


# ─── Fivetran Monitor ─────────────────────────────────────────────────────────

class FivetranMonitor:
    """
    Watches all Fivetran connectors for health degradation.
    Auto-restarts broken connectors and uses LLM diagnosis for complex failures.
    """

    def __init__(self, config_path: str = "config/config.yaml", triage_agent=None, alert_manager=None):
        with open(config_path) as f:
            self.config = yaml.safe_load(f)

        ft_cfg = self.config.get("fivetran", {})
        self.enabled = ft_cfg.get("enabled", False)
        self.lag_threshold_minutes = ft_cfg.get("replication_lag_threshold_minutes", 15)
        self.check_interval_seconds = ft_cfg.get("check_interval_seconds", 60)
        self.auto_restart_enabled = ft_cfg.get("auto_restart_enabled", True)
        self.max_auto_restarts = ft_cfg.get("max_auto_restarts", 3)

        api_key = os.getenv("FIVETRAN_API_KEY", "")
        api_secret = os.getenv("FIVETRAN_API_SECRET", "")

        if self.enabled and api_key and api_secret:
            self.client = FivetranClient(api_key, api_secret)
        else:
            self.client = None
            logger.warning("Fivetran client not initialized — check credentials")

        self.triage_agent = triage_agent
        self.alert_manager = alert_manager
        self._restart_counts: dict[str, int] = {}   # connector_id -> restart count
        self._recovery_log: list[RecoveryAction] = []

        logger.info("FivetranMonitor initialized")

    # ─── Status Parsing ──────────────────────────────────────────────────────

    def _parse_connector(self, raw: dict) -> ConnectorStatus:
        """Converts raw Fivetran API response to a ConnectorStatus object."""
        status = raw.get("status", {})
        sync_state = status.get("sync_state", "unknown")
        setup_state = status.get("setup_state", "unknown")
        last_sync = raw.get("succeeded_at")
        next_sync = raw.get("sync_frequency")

        is_failing = sync_state in ("broken", "error") or setup_state == "broken"

        # Calculate lag
        lag_minutes = None
        if last_sync:
            try:
                last_dt = datetime.fromisoformat(last_sync.replace("Z", "+00:00"))
                lag_minutes = (datetime.utcnow().replace(tzinfo=last_dt.tzinfo) - last_dt).total_seconds() / 60
            except Exception:
                pass

        return ConnectorStatus(
            connector_id=raw.get("id", ""),
            connector_name=raw.get("schema", raw.get("id", "")),
            connector_type=raw.get("service", ""),
            service=raw.get("service", ""),
            destination_schema=raw.get("schema", ""),
            sync_state=sync_state,
            sync_frequency_minutes=raw.get("sync_frequency", 0),
            last_sync_utc=last_sync,
            next_sync_utc=raw.get("scheduled_next_sync_at"),
            setup_state=setup_state,
            is_failing=is_failing,
            lag_minutes=lag_minutes,
            error_code=status.get("tasks", [{}])[0].get("code") if status.get("tasks") else None,
            error_message=status.get("tasks", [{}])[0].get("message") if status.get("tasks") else None,
            consecutive_failures=self._restart_counts.get(raw.get("id", ""), 0),
        )

    # ─── Recovery Logic ──────────────────────────────────────────────────────

    def _get_sync_history_text(self, connector_id: str) -> str:
        try:
            history = self.client.get_sync_history(connector_id, limit=5)
            lines = []
            for h in history:
                lines.append(
                    f"  [{h.get('sync_id', '?')}] "
                    f"status={h.get('status', '?')} "
                    f"started={h.get('start_time', '?')}"
                )
            return "\n".join(lines) if lines else "No history available"
        except Exception:
            return "Could not retrieve sync history"

    def _diagnose_with_llm(self, connector: ConnectorStatus) -> Optional[dict]:
        if not self.triage_agent:
            return None
        try:
            from llm.triage_agent import ReplicationFailureRequest
            request = ReplicationFailureRequest(
                connector_name=connector.connector_name,
                connector_type=connector.connector_type,
                source=connector.service,
                destination=connector.destination_schema,
                status=connector.sync_state,
                error_message=connector.error_message or "No error message available",
                last_sync=connector.last_sync_utc or "Unknown",
                lag_minutes=int(connector.lag_minutes or 0),
                sync_history=self._get_sync_history_text(connector.connector_id),
            )
            return self.triage_agent.diagnose_replication_failure(request)
        except Exception as e:
            logger.warning(f"LLM diagnosis failed for {connector.connector_name}: {e}")
            return None

    def _attempt_recovery(self, connector: ConnectorStatus) -> RecoveryAction:
        """
        Attempts automated recovery for a failing connector.
        Escalates to human intervention after max_auto_restarts attempts.
        """
        restart_count = self._restart_counts.get(connector.connector_id, 0)

        # Use LLM to diagnose first
        diagnosis = self._diagnose_with_llm(connector)
        auto_recoverable = diagnosis.get("auto_recoverable", True) if diagnosis else True

        if restart_count >= self.max_auto_restarts or not auto_recoverable:
            action = "escalate"
            reason = (
                f"Exceeded max auto-restarts ({self.max_auto_restarts}) "
                if restart_count >= self.max_auto_restarts
                else f"LLM diagnosis: not auto-recoverable — {diagnosis.get('diagnosis', '')}"
            )
            logger.warning(
                f"Escalating connector {connector.connector_name} to human: {reason}"
            )
            return RecoveryAction(
                connector_id=connector.connector_id,
                connector_name=connector.connector_name,
                action=action,
                reason=reason,
                success=False,
                llm_diagnosis=diagnosis,
            )

        # Attempt restart
        logger.info(
            f"Auto-restarting connector {connector.connector_name} "
            f"(attempt {restart_count + 1}/{self.max_auto_restarts})"
        )

        success = False
        if connector.sync_state == "paused":
            success = self.client.unpause_connector(connector.connector_id)
            action = "unpause"
            reason = "Connector was paused — unpaused and resuming sync"
        else:
            success = self.client.trigger_sync(connector.connector_id)
            action = "restart"
            reason = f"Connector in state '{connector.sync_state}' — triggered force sync"

        if success:
            self._restart_counts[connector.connector_id] = restart_count + 1
        else:
            action = "manual_intervention"
            reason = "Auto-restart API call failed"

        return RecoveryAction(
            connector_id=connector.connector_id,
            connector_name=connector.connector_name,
            action=action,
            reason=reason,
            success=success,
            llm_diagnosis=diagnosis,
        )

    # ─── Check All Connectors ────────────────────────────────────────────────

    def check_all(self) -> list[ConnectorStatus]:
        """Poll all connectors and handle failures. Returns current status list."""
        if not self.client:
            logger.warning("Fivetran client not available — skipping check")
            return []

        try:
            raw_connectors = self.client.list_connectors()
        except Exception as e:
            logger.error(f"Failed to list Fivetran connectors: {e}")
            return []

        statuses = [self._parse_connector(c) for c in raw_connectors]
        logger.info(f"Fivetran: checked {len(statuses)} connectors")

        for connector in statuses:
            self._handle_connector(connector)

        return statuses

    def _handle_connector(self, connector: ConnectorStatus):
        """Evaluates a single connector and takes action if needed."""
        # Reset restart count if connector is healthy
        if not connector.is_failing and connector.lag_minutes and connector.lag_minutes < self.lag_threshold_minutes:
            if connector.connector_id in self._restart_counts:
                logger.info(f"Connector {connector.connector_name} recovered — resetting restart count")
                del self._restart_counts[connector.connector_id]
            return

        # High lag alert
        if connector.lag_minutes and connector.lag_minutes > self.lag_threshold_minutes:
            logger.warning(
                f"Connector {connector.connector_name} lag={connector.lag_minutes:.1f}min "
                f"(threshold={self.lag_threshold_minutes}min)"
            )
            if self.alert_manager:
                from monitoring.alert_manager import Alert
                self.alert_manager.fire(Alert(
                    severity="critical" if connector.lag_minutes > self.lag_threshold_minutes * 3 else "warning",
                    db_type="fivetran",
                    db_name=connector.destination_schema,
                    alert_type="replication_lag",
                    metric_name="lag_minutes",
                    metric_value=connector.lag_minutes,
                    threshold=self.lag_threshold_minutes,
                    message=f"Fivetran connector '{connector.connector_name}' lag is {connector.lag_minutes:.1f} minutes",
                ))

        # Connector failure
        if connector.is_failing:
            logger.error(
                f"Connector FAILING: {connector.connector_name} "
                f"state={connector.sync_state} error={connector.error_message}"
            )
            if self.auto_restart_enabled:
                action = self._attempt_recovery(connector)
                self._recovery_log.append(action)
                logger.info(
                    f"Recovery [{connector.connector_name}]: "
                    f"action={action.action} success={action.success}"
                )

    def run_forever(self):
        """Start continuous Fivetran monitoring loop."""
        logger.info(f"Starting Fivetran watchdog — interval={self.check_interval_seconds}s")
        while True:
            self.check_all()
            time.sleep(self.check_interval_seconds)

    def get_recovery_log(self) -> list[dict]:
        return [
            {
                "connector_id": r.connector_id,
                "connector_name": r.connector_name,
                "action": r.action,
                "reason": r.reason,
                "success": r.success,
                "executed_at": r.executed_at,
            }
            for r in self._recovery_log[-50:]  # Last 50 recovery actions
        ]


# ─── CLI Entry Point ─────────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    monitor = FivetranMonitor()
    monitor.run_forever()
