"""
Alert Manager — Routes database health alerts to Slack and email.
Deduplicates noisy alerts within a configurable time window.
Enriches critical alerts with LLM root-cause analysis via the triage agent.
"""

import hashlib
import json
import logging
import os
import smtplib
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional

import requests
import yaml
from dotenv import load_dotenv

load_dotenv("config/.env")

logger = logging.getLogger(__name__)


# ─── Alert Model ─────────────────────────────────────────────────────────────

@dataclass
class Alert:
    severity: str              # critical | warning | info
    db_type: str
    db_name: str
    alert_type: str            # connectivity | slow_query | high_connections | replication_lag
    metric_name: str
    metric_value: float
    threshold: float
    message: str
    enrichment: Optional[dict] = None    # LLM-generated context
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    alert_id: str = field(default="")

    def __post_init__(self):
        if not self.alert_id:
            fingerprint = f"{self.db_type}:{self.db_name}:{self.alert_type}:{self.metric_name}"
            self.alert_id = hashlib.md5(fingerprint.encode()).hexdigest()[:12]


# ─── Alert Manager ────────────────────────────────────────────────────────────

class AlertManager:
    """
    Handles alert routing, deduplication, and LLM enrichment.
    Supports Slack (by channel severity), email (critical only by default).
    """

    def __init__(self, config_path: str = "config/config.yaml", triage_agent=None):
        with open(config_path) as f:
            self.config = yaml.safe_load(f)

        self._alert_config = self.config.get("alerts", {})
        self._llm_config = self.config.get("llm", {})
        self._dedup_window_minutes = self._alert_config.get("deduplication_window_minutes", 15)
        self._dedup_cache: dict[str, datetime] = {}  # alert_id -> last_sent_time

        # Optional LLM triage agent for alert enrichment
        self.triage_agent = triage_agent

        logger.info("AlertManager initialized")

    # ─── Deduplication ──────────────────────────────────────────────────────

    def _is_duplicate(self, alert: Alert) -> bool:
        """Suppresses repeated alerts for the same issue within the dedup window."""
        last_sent = self._dedup_cache.get(alert.alert_id)
        if last_sent:
            window = timedelta(minutes=self._dedup_window_minutes)
            if datetime.utcnow() - last_sent < window:
                logger.debug(f"Suppressing duplicate alert {alert.alert_id} ({alert.alert_type})")
                return True
        return False

    def _mark_sent(self, alert: Alert):
        self._dedup_cache[alert.alert_id] = datetime.utcnow()

    # ─── LLM Enrichment ─────────────────────────────────────────────────────

    def _enrich_with_llm(self, alert: Alert) -> Optional[dict]:
        """
        Calls the LLM triage agent to enrich the alert with root-cause context.
        Only runs for severities specified in config (default: critical + warning).
        """
        enrich_severities = self._llm_config.get("enrich_on_severities", ["critical"])
        if alert.severity not in enrich_severities:
            return None
        if not self.triage_agent:
            return None

        try:
            from llm.triage_agent import AlertEnrichmentRequest
            request = AlertEnrichmentRequest(
                alert_type=alert.alert_type,
                db_type=alert.db_type,
                db_name=alert.db_name,
                metric_name=alert.metric_name,
                metric_value=alert.metric_value,
                threshold=alert.threshold,
                recent_metrics=alert.message,
                timestamp=alert.timestamp,
            )
            enrichment = self.triage_agent.enrich_alert(request)
            logger.info(f"Alert {alert.alert_id} enriched by LLM in {enrichment.get('llm_latency_ms', 0):.0f}ms")
            return enrichment
        except Exception as e:
            logger.warning(f"LLM enrichment failed for alert {alert.alert_id}: {e}")
            return None

    # ─── Slack Notification ──────────────────────────────────────────────────

    def _send_slack(self, alert: Alert):
        slack_cfg = self._alert_config.get("slack", {})
        if not slack_cfg.get("enabled"):
            return

        webhook_url = os.getenv("SLACK_WEBHOOK_URL") or slack_cfg.get("webhook_url", "")
        if not webhook_url or webhook_url.startswith("${"):
            logger.warning("Slack webhook not configured — skipping Slack notification")
            return

        emoji = {"critical": "🔴", "warning": "🟡", "info": "🟢"}.get(alert.severity, "⚪")
        color = {"critical": "#FF0000", "warning": "#FFA500", "info": "#36A64F"}.get(alert.severity, "#808080")

        # Build base Slack blocks
        blocks = [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f"{emoji} DB Alert — {alert.db_type.upper()} / {alert.db_name}"},
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Severity:*\n{alert.severity.upper()}"},
                    {"type": "mrkdwn", "text": f"*Type:*\n{alert.alert_type}"},
                    {"type": "mrkdwn", "text": f"*Metric:*\n{alert.metric_name} = {alert.metric_value:.1f} (threshold: {alert.threshold})"},
                    {"type": "mrkdwn", "text": f"*Time:*\n{alert.timestamp}"},
                ],
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Details:*\n{alert.message}"},
            },
        ]

        # Append LLM enrichment block if available
        if alert.enrichment and "likely_cause" in alert.enrichment:
            e = alert.enrichment
            steps = "\n".join(f"• {s}" for s in e.get("immediate_steps", []))
            blocks.append({
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        f"*🤖 AI Analysis:*\n"
                        f"*Likely Cause:* {e.get('likely_cause', 'Unknown')}\n"
                        f"*Impact:* {e.get('business_impact', 'Unknown')}\n"
                        f"*Immediate Steps:*\n{steps}"
                    ),
                },
            })

        payload = {"blocks": blocks, "attachments": [{"color": color, "fallback": alert.message}]}

        try:
            resp = requests.post(webhook_url, json=payload, timeout=10)
            resp.raise_for_status()
            logger.info(f"Slack alert sent: {alert.alert_id} [{alert.severity}]")
        except Exception as e:
            logger.error(f"Slack notification failed: {e}")

    # ─── Email Notification ──────────────────────────────────────────────────

    def _send_email(self, alert: Alert):
        email_cfg = self._alert_config.get("email", {})
        if not email_cfg.get("enabled"):
            return

        min_severity = email_cfg.get("severity_threshold", "critical")
        severity_order = ["info", "warning", "critical"]
        if severity_order.index(alert.severity) < severity_order.index(min_severity):
            return  # Below threshold

        smtp_host = os.getenv("SMTP_HOST", "")
        smtp_user = os.getenv("SMTP_USER", "")
        smtp_pass = os.getenv("SMTP_PASSWORD", "")
        to_addr = os.getenv("ALERT_EMAIL_TO", "")

        if not all([smtp_host, smtp_user, smtp_pass, to_addr]):
            logger.warning("SMTP not fully configured — skipping email")
            return

        subject = f"[{alert.severity.upper()}] DB Alert: {alert.db_type}/{alert.db_name} — {alert.alert_type}"

        enrichment_html = ""
        if alert.enrichment and "likely_cause" in alert.enrichment:
            e = alert.enrichment
            steps_html = "".join(f"<li>{s}</li>" for s in e.get("immediate_steps", []))
            enrichment_html = f"""
            <hr>
            <h3>🤖 AI Root-Cause Analysis</h3>
            <p><strong>Likely Cause:</strong> {e.get('likely_cause', 'N/A')}</p>
            <p><strong>Business Impact:</strong> {e.get('business_impact', 'N/A')}</p>
            <p><strong>Immediate Steps:</strong></p>
            <ol>{steps_html}</ol>
            <p><strong>Escalate If:</strong> {e.get('escalate_if', 'N/A')}</p>
            """

        html_body = f"""
        <html><body>
        <h2>Database Alert — {alert.severity.upper()}</h2>
        <table border="1" cellpadding="6" cellspacing="0">
          <tr><td><strong>Database</strong></td><td>{alert.db_type} / {alert.db_name}</td></tr>
          <tr><td><strong>Alert Type</strong></td><td>{alert.alert_type}</td></tr>
          <tr><td><strong>Metric</strong></td><td>{alert.metric_name} = {alert.metric_value:.2f} (threshold: {alert.threshold})</td></tr>
          <tr><td><strong>Timestamp</strong></td><td>{alert.timestamp}</td></tr>
          <tr><td><strong>Details</strong></td><td>{alert.message}</td></tr>
        </table>
        {enrichment_html}
        </body></html>
        """

        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = smtp_user
        msg["To"] = to_addr
        msg.attach(MIMEText(html_body, "html"))

        try:
            with smtplib.SMTP(smtp_host, 587, timeout=15) as server:
                server.starttls()
                server.login(smtp_user, smtp_pass)
                server.sendmail(smtp_user, [to_addr], msg.as_string())
            logger.info(f"Email alert sent: {alert.alert_id} to {to_addr}")
        except Exception as e:
            logger.error(f"Email notification failed: {e}")

    # ─── Public API ─────────────────────────────────────────────────────────

    def fire(self, alert: Alert):
        """
        Main entry point. Deduplicates, optionally enriches with LLM,
        then routes to configured channels.
        """
        if self._is_duplicate(alert):
            return

        # LLM enrichment (non-blocking enrichment failure doesn't drop the alert)
        alert.enrichment = self._enrich_with_llm(alert)

        self._send_slack(alert)
        self._send_email(alert)
        self._mark_sent(alert)

        logger.info(
            f"Alert fired: id={alert.alert_id} severity={alert.severity} "
            f"type={alert.alert_type} db={alert.db_type}/{alert.db_name}"
        )

    def fire_from_health(self, health_snapshot: dict):
        """
        Convenience method: converts a health check snapshot into alerts.
        Called by the monitoring loop after each poll cycle.
        """
        thresholds = self.config.get("health_thresholds", {})

        if not health_snapshot.get("is_reachable"):
            self.fire(Alert(
                severity="critical",
                db_type=health_snapshot["db_type"],
                db_name=health_snapshot["db_name"],
                alert_type="connectivity",
                metric_name="reachable",
                metric_value=0,
                threshold=1,
                message=f"Database is unreachable. Error: {health_snapshot.get('error', 'Unknown')}",
            ))

        conn_pct = health_snapshot.get("connection_pct", 0)
        conn_threshold = thresholds.get("connection_pool_pct", 80)
        if conn_pct > conn_threshold:
            self.fire(Alert(
                severity="critical" if conn_pct > 90 else "warning",
                db_type=health_snapshot["db_type"],
                db_name=health_snapshot["db_name"],
                alert_type="high_connections",
                metric_name="connection_pct",
                metric_value=conn_pct,
                threshold=conn_threshold,
                message=f"Connection pool at {conn_pct:.1f}% ({health_snapshot['active_connections']} active)",
            ))

        lag = health_snapshot.get("replication_lag_seconds")
        lag_threshold = thresholds.get("replication_lag_seconds", 60)
        if lag is not None and lag > lag_threshold:
            self.fire(Alert(
                severity="critical" if lag > lag_threshold * 3 else "warning",
                db_type=health_snapshot["db_type"],
                db_name=health_snapshot["db_name"],
                alert_type="replication_lag",
                metric_name="replication_lag_seconds",
                metric_value=lag,
                threshold=lag_threshold,
                message=f"Replication lag is {lag:.0f}s (threshold: {lag_threshold}s)",
            ))
