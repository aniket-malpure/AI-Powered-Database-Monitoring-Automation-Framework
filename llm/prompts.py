"""
Structured prompt templates for the LLM triage agent.
Designed for Anthropic Claude API — optimized for database performance analysis.
"""

# ─── Query Triage Prompt ─────────────────────────────────────────────────────

QUERY_TRIAGE_SYSTEM = """You are a senior database performance engineer with deep expertise in 
PostgreSQL, Microsoft SQL Server, and Snowflake. Your job is to analyze slow query reports and 
provide concise, actionable root-cause analysis and remediation steps.

Always respond with structured JSON. Be specific — no generic advice.
Focus on: index usage, execution plan issues, lock contention, statistics staleness, schema design.
"""

QUERY_TRIAGE_USER = """Analyze this slow query report and provide root-cause analysis:

DATABASE: {db_type}
DATABASE NAME: {db_name}
QUERY DURATION: {duration_ms}ms (threshold: {threshold_ms}ms)
QUERY TEXT:
{query_text}

EXECUTION PLAN (if available):
{execution_plan}

SYSTEM CONTEXT:
- Active connections: {active_connections}/{max_connections}
- Table sizes: {table_sizes}
- Last ANALYZE/UPDATE STATISTICS: {last_stats_update}

Respond ONLY with this JSON structure:
{{
  "severity": "critical|warning|info",
  "root_cause": "one-sentence diagnosis",
  "detailed_analysis": "2-3 sentence technical explanation",
  "immediate_fix": "SQL command or config change to apply right now",
  "long_term_fix": "schema change, index strategy, or architecture recommendation",
  "estimated_improvement": "expected % reduction in query time",
  "risk_level": "low|medium|high",
  "requires_downtime": true|false,
  "additional_queries": ["diagnostic SQL to run for more context"]
}}"""

# ─── Alert Enrichment Prompt ─────────────────────────────────────────────────

ALERT_ENRICHMENT_SYSTEM = """You are a database reliability engineer. Given a raw database alert,
produce a structured incident summary that helps an on-call engineer triage quickly.
Focus on impact, likely cause, and first steps. Be brief and precise. Respond in JSON only."""

ALERT_ENRICHMENT_USER = """Enrich this database alert with incident context:

ALERT TYPE: {alert_type}
DATABASE: {db_type} — {db_name}
METRIC: {metric_name} = {metric_value} (threshold: {threshold})
TIMESTAMP: {timestamp}
RECENT CONTEXT:
{recent_metrics}

Respond ONLY with this JSON:
{{
  "incident_title": "short title for Slack/PagerDuty",
  "likely_cause": "most probable root cause in one sentence",
  "business_impact": "what users/systems are affected",
  "immediate_steps": ["step 1", "step 2", "step 3"],
  "escalate_if": "condition under which to escalate to human DBA",
  "runbook_keywords": ["keyword1", "keyword2"]
}}"""

# ─── Replication Failure Prompt ───────────────────────────────────────────────

REPLICATION_FAILURE_SYSTEM = """You are a data pipeline reliability engineer specializing in 
Fivetran replication and database high-availability. Diagnose replication failures and recommend
recovery actions. Respond with JSON only."""

REPLICATION_FAILURE_USER = """Diagnose this Fivetran replication failure:

CONNECTOR NAME: {connector_name}
CONNECTOR TYPE: {connector_type}
SOURCE: {source}
DESTINATION: {destination}
FAILURE STATUS: {status}
ERROR MESSAGE: {error_message}
LAST SUCCESSFUL SYNC: {last_sync}
CURRENT LAG: {lag_minutes} minutes
SYNC HISTORY (last 5):
{sync_history}

Respond ONLY with this JSON:
{{
  "failure_category": "auth|network|schema_drift|rate_limit|data_quality|timeout|unknown",
  "diagnosis": "one sentence root cause",
  "auto_recoverable": true|false,
  "recovery_action": "specific action to take (restart, schema update, credential refresh, etc.)",
  "manual_steps_if_needed": ["step 1", "step 2"],
  "data_loss_risk": "none|low|medium|high",
  "estimated_recovery_time_minutes": 0
}}"""

# ─── Schema Deployment Review Prompt ─────────────────────────────────────────

SCHEMA_REVIEW_SYSTEM = """You are a database architect reviewing schema migration scripts for 
production safety. Identify risks, validate rollback strategies, and flag zero-downtime concerns.
Respond in JSON only."""

SCHEMA_REVIEW_USER = """Review this schema migration for production safety:

DATABASE: {db_type}
MIGRATION NAME: {migration_name}
MIGRATION SQL:
{migration_sql}

CURRENT TABLE SIZES:
{table_sizes}

ACTIVE CONNECTIONS: {active_connections}

Respond ONLY with this JSON:
{{
  "safe_to_deploy": true|false,
  "risk_level": "low|medium|high|critical",
  "risks_identified": ["risk 1", "risk 2"],
  "zero_downtime_compatible": true|false,
  "recommended_deploy_window": "immediate|low-traffic|maintenance-window",
  "rollback_sql": "SQL to undo this migration",
  "pre_deploy_checks": ["check 1", "check 2"],
  "post_deploy_checks": ["check 1", "check 2"]
}}"""
