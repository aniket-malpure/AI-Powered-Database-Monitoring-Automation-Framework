#!/usr/bin/env bash
# =============================================================================
# 24x7 Database Health Check Runner
# Runs continuously, polls DB health metrics, writes to log files
# for consumption by the Python monitoring engine and dashboard.
# =============================================================================

set -euo pipefail

# ── Config ────────────────────────────────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${LOG_DIR:-/var/log/db-monitoring}"
POLL_INTERVAL="${POLL_INTERVAL:-30}"
PG_HOST="${POSTGRES_HOST:-localhost}"
PG_USER="${POSTGRES_USER:-monitor}"
PG_DB="${POSTGRES_DB:-production_db}"
MSSQL_HOST="${MSSQL_HOST:-localhost}"
SLACK_WEBHOOK="${SLACK_WEBHOOK_URL:-}"
CRITICAL_THRESHOLD_CONNECTIONS=90   # % connection pool usage
CRITICAL_THRESHOLD_LAG=60           # seconds replication lag

# ── Setup ─────────────────────────────────────────────────────────────────────
mkdir -p "${LOG_DIR}"
HEALTH_LOG="${LOG_DIR}/health.log"
ALERT_LOG="${LOG_DIR}/alerts.log"
METRICS_JSON="${LOG_DIR}/latest_metrics.json"

log() {
    local level="$1"
    shift
    echo "$(date -u '+%Y-%m-%dT%H:%M:%SZ') | ${level} | $*" | tee -a "${HEALTH_LOG}"
}

alert() {
    local severity="$1"
    local message="$2"
    log "${severity}" "${message}"
    echo "$(date -u '+%Y-%m-%dT%H:%M:%SZ') | ${severity} | ${message}" >> "${ALERT_LOG}"

    # Send Slack webhook if configured
    if [[ -n "${SLACK_WEBHOOK}" ]]; then
        local emoji="🔴"
        [[ "${severity}" == "WARNING" ]] && emoji="🟡"
        curl -s -X POST "${SLACK_WEBHOOK}" \
            -H 'Content-type: application/json' \
            --data "{\"text\":\"${emoji} [${severity}] DB Health: ${message}\"}" \
            > /dev/null 2>&1 || true
    fi
}

# ── PostgreSQL Health Check ───────────────────────────────────────────────────
check_postgresql() {
    local db="${1:-${PG_DB}}"
    log "INFO" "Checking PostgreSQL: ${PG_HOST}/${db}"

    # Connection test + response time
    local start_ns
    start_ns=$(date +%s%N)

    if ! PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
        -h "${PG_HOST}" -U "${PG_USER}" -d "${db}" \
        -c "SELECT 1;" > /dev/null 2>&1; then
        alert "CRITICAL" "PostgreSQL ${db} on ${PG_HOST} is UNREACHABLE"
        return 1
    fi

    local end_ns
    end_ns=$(date +%s%N)
    local response_ms=$(( (end_ns - start_ns) / 1000000 ))

    if [[ ${response_ms} -gt 500 ]]; then
        alert "WARNING" "PostgreSQL ${db} slow response: ${response_ms}ms (threshold: 500ms)"
    fi

    # Active connections
    local conn_info
    conn_info=$(PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
        -h "${PG_HOST}" -U "${PG_USER}" -d "${db}" -t -A \
        -c "SELECT count(*)::int AS active,
                   (SELECT setting::int FROM pg_settings WHERE name='max_connections') AS max
            FROM pg_stat_activity WHERE state != 'idle';" 2>/dev/null || echo "0|100")

    local active max conn_pct
    active=$(echo "${conn_info}" | awk -F'|' '{print $1}' | tr -d ' ')
    max=$(echo "${conn_info}" | awk -F'|' '{print $2}' | tr -d ' ')
    active="${active:-0}"
    max="${max:-100}"
    conn_pct=$(( active * 100 / max ))

    if [[ ${conn_pct} -gt ${CRITICAL_THRESHOLD_CONNECTIONS} ]]; then
        alert "CRITICAL" "PostgreSQL ${db}: connection pool at ${conn_pct}% (${active}/${max})"
    elif [[ ${conn_pct} -gt 75 ]]; then
        alert "WARNING" "PostgreSQL ${db}: connection pool at ${conn_pct}% (${active}/${max})"
    fi

    # Long-running queries
    local long_query_count
    long_query_count=$(PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
        -h "${PG_HOST}" -U "${PG_USER}" -d "${db}" -t -A \
        -c "SELECT count(*) FROM pg_stat_activity
            WHERE state = 'active'
              AND now() - query_start > interval '5 minutes';" 2>/dev/null || echo "0")

    if [[ ${long_query_count:-0} -gt 5 ]]; then
        alert "WARNING" "PostgreSQL ${db}: ${long_query_count} queries running > 5 minutes"
    fi

    # Replication lag (if replica)
    local repl_lag
    repl_lag=$(PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
        -h "${PG_HOST}" -U "${PG_USER}" -d "${db}" -t -A \
        -c "SELECT COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))::int, -1)
            WHERE pg_is_in_recovery();" 2>/dev/null || echo "-1")

    if [[ ${repl_lag:-(-1)} -gt ${CRITICAL_THRESHOLD_LAG} ]]; then
        alert "CRITICAL" "PostgreSQL ${db} replication lag: ${repl_lag}s (threshold: ${CRITICAL_THRESHOLD_LAG}s)"
    fi

    log "INFO" "PostgreSQL ${db}: OK | response=${response_ms}ms | connections=${active}/${max} (${conn_pct}%) | long_queries=${long_query_count:-0} | repl_lag=${repl_lag:-N/A}s"

    # Write metrics to JSON for Python consumer
    cat > "${METRICS_JSON}.tmp" <<EOF
{
  "timestamp": "$(date -u '+%Y-%m-%dT%H:%M:%SZ')",
  "postgresql": {
    "db_name": "${db}",
    "reachable": true,
    "response_ms": ${response_ms},
    "active_connections": ${active:-0},
    "max_connections": ${max:-100},
    "connection_pct": ${conn_pct},
    "long_queries": ${long_query_count:-0},
    "replication_lag_seconds": ${repl_lag:--1}
  }
}
EOF
    mv "${METRICS_JSON}.tmp" "${METRICS_JSON}"
}

# ── System Resource Check ─────────────────────────────────────────────────────
check_system_resources() {
    log "INFO" "Checking system resources"

    # CPU load average (1-minute)
    local cpu_load
    cpu_load=$(awk '{print $1}' /proc/loadavg)
    local cpu_cores
    cpu_cores=$(nproc)
    local load_pct
    load_pct=$(echo "${cpu_load} ${cpu_cores}" | awk '{printf "%.0f", ($1/$2)*100}')

    if [[ ${load_pct} -gt 85 ]]; then
        alert "WARNING" "High CPU load: ${cpu_load} (${load_pct}% of ${cpu_cores} cores)"
    fi

    # Memory usage
    local mem_used mem_total mem_pct
    mem_used=$(free -m | awk 'NR==2{print $3}')
    mem_total=$(free -m | awk 'NR==2{print $2}')
    mem_pct=$(( mem_used * 100 / mem_total ))

    if [[ ${mem_pct} -gt 90 ]]; then
        alert "CRITICAL" "High memory usage: ${mem_pct}% (${mem_used}M / ${mem_total}M)"
    elif [[ ${mem_pct} -gt 80 ]]; then
        alert "WARNING" "Memory usage: ${mem_pct}% (${mem_used}M / ${mem_total}M)"
    fi

    # Disk usage for PostgreSQL data dir
    local pg_disk_path="${PGDATA:-/var/lib/postgresql}"
    if [[ -d "${pg_disk_path}" ]]; then
        local disk_pct
        disk_pct=$(df "${pg_disk_path}" | awk 'NR==2{gsub(/%/,""); print $5}')
        if [[ ${disk_pct:-0} -gt 80 ]]; then
            alert "WARNING" "PostgreSQL disk usage at ${disk_pct}% on ${pg_disk_path}"
        fi
    fi

    log "INFO" "System: CPU=${load_pct}% | MEM=${mem_pct}% | ..."
}

# ── Main Loop ─────────────────────────────────────────────────────────────────
main() {
    log "INFO" "=== DB Health Monitor started | interval=${POLL_INTERVAL}s ==="
    log "INFO" "Logging to: ${LOG_DIR}"

    while true; do
        local cycle_start
        cycle_start=$(date +%s)

        check_system_resources || true
        check_postgresql "${PG_DB}" || true

        local cycle_end elapsed
        cycle_end=$(date +%s)
        elapsed=$(( cycle_end - cycle_start ))

        log "INFO" "Health cycle complete in ${elapsed}s — sleeping ${POLL_INTERVAL}s"
        sleep "${POLL_INTERVAL}"
    done
}

# ── Signal Handling ───────────────────────────────────────────────────────────
cleanup() {
    log "INFO" "Health monitor shutting down (PID $$)"
    exit 0
}
trap cleanup SIGTERM SIGINT

main "$@"
