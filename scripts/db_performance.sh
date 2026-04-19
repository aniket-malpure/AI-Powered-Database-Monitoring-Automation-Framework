#!/usr/bin/env bash
# =============================================================================
# Database Performance Diagnostics Script
# Collects OS-level and PostgreSQL performance data in one pass.
# Output is structured for LLM triage agent consumption.
# =============================================================================

set -euo pipefail

PG_HOST="${POSTGRES_HOST:-localhost}"
PG_USER="${POSTGRES_USER:-monitor}"
PG_DB="${POSTGRES_DB:-production_db}"
OUTPUT_DIR="${OUTPUT_DIR:-/tmp/db_diagnostics}"
TIMESTAMP=$(date -u '+%Y%m%d_%H%M%SZ')
REPORT_FILE="${OUTPUT_DIR}/diag_${TIMESTAMP}.txt"

mkdir -p "${OUTPUT_DIR}"

pg_exec() {
    PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
        -h "${PG_HOST}" -U "${PG_USER}" -d "${PG_DB}" \
        -t -A "$@" 2>/dev/null || echo "QUERY_FAILED"
}

section() {
    echo ""
    echo "══════════════════════════════════════════════════════════"
    echo "  $1"
    echo "══════════════════════════════════════════════════════════"
}

{
    echo "DB Performance Diagnostics Report"
    echo "Generated: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    echo "Host: $(hostname)"

    # ── OS Metrics ────────────────────────────────────────────────────────
    section "OS: CPU & Load"
    echo "Load average (1/5/15 min): $(cat /proc/loadavg)"
    echo "CPU cores: $(nproc)"
    echo "CPU usage breakdown:"
    top -bn1 | grep "Cpu(s)" | awk '{print "  user:", $2, "| sys:", $4, "| idle:", $8}'

    section "OS: Memory"
    free -h

    section "OS: Disk I/O"
    if command -v iostat &> /dev/null; then
        iostat -x 1 3 | tail -20
    else
        cat /proc/diskstats | awk '{print $3, "reads:", $4, "writes:", $8}' | head -10
    fi

    section "OS: Network Connections"
    ss -s 2>/dev/null | head -10 || netstat -s 2>/dev/null | head -10 || echo "ss/netstat not available"

    section "OS: Open File Descriptors"
    echo "System-wide FD usage:"
    cat /proc/sys/fs/file-nr 2>/dev/null || echo "N/A"
    echo "PostgreSQL FD count:"
    pgrep -x postgres | head -1 | xargs -I{} ls /proc/{}/fd 2>/dev/null | wc -l || echo "N/A"

    # ── PostgreSQL Metrics ────────────────────────────────────────────────
    section "PG: Version & Uptime"
    pg_exec -c "SELECT version();"
    pg_exec -c "SELECT pg_postmaster_start_time(), now() - pg_postmaster_start_time() AS uptime;"

    section "PG: Connection Summary"
    pg_exec -c "SELECT state, wait_event_type, count(*) FROM pg_stat_activity GROUP BY 1,2 ORDER BY 3 DESC;"

    section "PG: Active Long-Running Queries (>5s)"
    pg_exec -c "SELECT pid,
                       now() - query_start AS duration,
                       state,
                       wait_event,
                       left(query, 120) AS query_snippet
                FROM pg_stat_activity
                WHERE state != 'idle'
                  AND now() - query_start > interval '5 seconds'
                ORDER BY duration DESC LIMIT 20;"

    section "PG: Lock Wait Chains"
    pg_exec -c "SELECT blocked.pid AS blocked_pid,
                       blocked_activity.query AS blocked_query,
                       blocking.pid AS blocking_pid,
                       blocking_activity.query AS blocking_query
                FROM pg_catalog.pg_locks blocked
                JOIN pg_catalog.pg_stat_activity blocked_activity ON blocked_activity.pid = blocked.pid
                JOIN pg_catalog.pg_locks blocking ON blocking.locktype = blocked.locktype
                    AND blocking.relation IS NOT DISTINCT FROM blocked.relation
                    AND blocking.page IS NOT DISTINCT FROM blocked.page
                    AND blocking.tuple IS NOT DISTINCT FROM blocked.tuple
                    AND blocking.transactionid IS NOT DISTINCT FROM blocked.transactionid
                    AND blocking.pid != blocked.pid
                JOIN pg_catalog.pg_stat_activity blocking_activity ON blocking_activity.pid = blocking.pid
                WHERE NOT blocked.granted LIMIT 20;"

    section "PG: Table Bloat (Top 10 by dead tuples)"
    pg_exec -c "SELECT schemaname, relname, n_live_tup, n_dead_tup,
                       round(100 * n_dead_tup::numeric / NULLIF(n_live_tup + n_dead_tup, 0), 2) AS dead_pct,
                       last_vacuum, last_autovacuum
                FROM pg_stat_user_tables
                WHERE n_dead_tup > 1000
                ORDER BY n_dead_tup DESC LIMIT 10;"

    section "PG: Index Usage (Unused Indexes)"
    pg_exec -c "SELECT schemaname, relname, indexrelname,
                       pg_size_pretty(pg_relation_size(indexrelid)) AS size,
                       idx_scan
                FROM pg_stat_user_indexes
                WHERE idx_scan < 5
                  AND pg_relation_size(indexrelid) > 5 * 1024 * 1024
                ORDER BY pg_relation_size(indexrelid) DESC LIMIT 10;"

    section "PG: Replication Status"
    pg_exec -c "SELECT client_addr, state, sent_lsn, write_lsn, replay_lsn,
                       write_lag, flush_lag, replay_lag
                FROM pg_stat_replication;"
    echo "Is replica: $(pg_exec -c 'SELECT pg_is_in_recovery();')"
    echo "Replication lag: $(pg_exec -c "SELECT COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))::int, -1) || ' seconds';")"

    section "PG: Cache Hit Ratio"
    pg_exec -c "SELECT schemaname, relname,
                       round(heap_blks_hit::numeric / NULLIF(heap_blks_hit + heap_blks_read, 0) * 100, 2) AS cache_hit_pct
                FROM pg_statio_user_tables
                WHERE heap_blks_hit + heap_blks_read > 0
                ORDER BY cache_hit_pct ASC LIMIT 10;"

    section "PG: Checkpoint Activity"
    pg_exec -c "SELECT checkpoints_timed, checkpoints_req,
                       round(checkpoint_write_time / 1000, 2) AS write_seconds,
                       round(checkpoint_sync_time / 1000, 2) AS sync_seconds
                FROM pg_stat_bgwriter;"

    echo ""
    echo "═══════════════════════════════════════════════════"
    echo "  Report saved to: ${REPORT_FILE}"
    echo "═══════════════════════════════════════════════════"

} | tee "${REPORT_FILE}"

echo "Diagnostics complete. Report: ${REPORT_FILE}"
