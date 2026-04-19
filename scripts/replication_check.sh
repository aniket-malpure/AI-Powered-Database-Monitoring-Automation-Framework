#!/usr/bin/env bash
# =============================================================================
# Replication Lag Monitor
# Checks PostgreSQL streaming replication AND Fivetran connector lag.
# Sends Slack alert if lag exceeds threshold. Designed for cron or systemd timer.
# =============================================================================

set -euo pipefail

PG_HOST="${POSTGRES_HOST:-localhost}"
PG_USER="${POSTGRES_USER:-monitor}"
PG_DB="${POSTGRES_DB:-production_db}"
LAG_THRESHOLD_SECONDS="${LAG_THRESHOLD_SECONDS:-60}"
FIVETRAN_LAG_MINUTES="${FIVETRAN_LAG_MINUTES:-15}"
SLACK_WEBHOOK="${SLACK_WEBHOOK_URL:-}"
LOG_FILE="${LOG_DIR:-/var/log/db-monitoring}/replication.log"

mkdir -p "$(dirname "${LOG_FILE}")"

log() { echo "$(date -u '+%Y-%m-%dT%H:%M:%SZ') | $1 | $2" | tee -a "${LOG_FILE}"; }

send_slack() {
    local severity="$1" message="$2"
    [[ -z "${SLACK_WEBHOOK}" ]] && return 0
    local emoji="🔴"; [[ "${severity}" == "WARNING" ]] && emoji="🟡"
    curl -s -X POST "${SLACK_WEBHOOK}" \
        -H 'Content-type: application/json' \
        --data "{\"text\":\"${emoji} Replication [${severity}]: ${message}\"}" \
        > /dev/null 2>&1 || true
}

# ── PostgreSQL Streaming Replication ─────────────────────────────────────────
check_pg_replication() {
    log "INFO" "Checking PostgreSQL streaming replication"

    local is_replica
    is_replica=$(PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
        -h "${PG_HOST}" -U "${PG_USER}" -d "${PG_DB}" \
        -t -A -c "SELECT pg_is_in_recovery();" 2>/dev/null || echo "f")

    if [[ "${is_replica}" != "t" ]]; then
        # Check if this is a primary with standbys
        local standby_count
        standby_count=$(PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
            -h "${PG_HOST}" -U "${PG_USER}" -d "${PG_DB}" \
            -t -A -c "SELECT count(*) FROM pg_stat_replication;" 2>/dev/null || echo "0")

        if [[ "${standby_count:-0}" -gt 0 ]]; then
            log "INFO" "Primary node: ${standby_count} standby(s) connected"

            # Check for lagging standbys
            PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
                -h "${PG_HOST}" -U "${PG_USER}" -d "${PG_DB}" \
                -c "SELECT client_addr, state, replay_lag, write_lag, flush_lag
                    FROM pg_stat_replication
                    WHERE replay_lag > '${LAG_THRESHOLD_SECONDS} seconds'::interval;" \
                2>/dev/null | while read -r line; do
                    if [[ -n "${line}" && "${line}" != *"row"* ]]; then
                        log "WARNING" "Standby lag detected: ${line}"
                        send_slack "WARNING" "PostgreSQL standby lag exceeds ${LAG_THRESHOLD_SECONDS}s: ${line}"
                    fi
            done
        else
            log "INFO" "Primary node — no standbys configured"
        fi
        return 0
    fi

    # This is a replica — check lag from primary
    local lag_seconds
    lag_seconds=$(PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
        -h "${PG_HOST}" -U "${PG_USER}" -d "${PG_DB}" \
        -t -A \
        -c "SELECT COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))::int, -1);" \
        2>/dev/null || echo "-1")

    if [[ "${lag_seconds:-(-1)}" -eq -1 ]]; then
        log "WARNING" "Replication lag unknown — pg_last_xact_replay_timestamp() returned NULL (no recent activity?)"
        return 0
    fi

    if [[ "${lag_seconds}" -gt "${LAG_THRESHOLD_SECONDS}" ]]; then
        local msg="Replication lag is ${lag_seconds}s on ${PG_HOST}/${PG_DB} (threshold: ${LAG_THRESHOLD_SECONDS}s)"
        log "CRITICAL" "${msg}"
        send_slack "CRITICAL" "${msg}"

        # Attempt to resume WAL replay if paused
        local replay_status
        replay_status=$(PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
            -h "${PG_HOST}" -U "${PG_USER}" -d "${PG_DB}" \
            -t -A -c "SELECT pg_is_wal_replay_paused();" 2>/dev/null || echo "f")

        if [[ "${replay_status}" == "t" ]]; then
            log "INFO" "WAL replay is PAUSED — attempting pg_wal_replay_resume()"
            PGPASSWORD="${POSTGRES_PASSWORD:-}" psql \
                -h "${PG_HOST}" -U "${PG_USER}" -d "${PG_DB}" \
                -c "SELECT pg_wal_replay_resume();" > /dev/null 2>&1 || true
            log "INFO" "pg_wal_replay_resume() called"
        fi
    else
        log "INFO" "Replication lag: ${lag_seconds}s (OK — threshold ${LAG_THRESHOLD_SECONDS}s)"
    fi
}

# ── Fivetran Connector Lag (via Python) ───────────────────────────────────────
check_fivetran_lag() {
    command -v python3 > /dev/null 2>&1 || { log "WARNING" "python3 not found — skipping Fivetran check"; return 0; }
    [[ -z "${FIVETRAN_API_KEY:-}" ]] && { log "INFO" "FIVETRAN_API_KEY not set — skipping"; return 0; }

    log "INFO" "Checking Fivetran connector lag"

    python3 - <<'PYEOF'
import os, sys, json
from datetime import datetime, timezone

try:
    import requests
    api_key = os.environ.get("FIVETRAN_API_KEY", "")
    api_secret = os.environ.get("FIVETRAN_API_SECRET", "")
    lag_threshold = int(os.environ.get("FIVETRAN_LAG_MINUTES", "15"))

    if not api_key:
        print("FIVETRAN_API_KEY not set — skipping")
        sys.exit(0)

    resp = requests.get(
        "https://api.fivetran.com/v1/connectors",
        auth=(api_key, api_secret),
        headers={"Accept": "application/json;version=2"},
        timeout=30,
    )
    resp.raise_for_status()
    connectors = resp.json().get("data", {}).get("items", [])

    lagging = []
    for c in connectors:
        last_sync = c.get("succeeded_at")
        if last_sync:
            try:
                last_dt = datetime.fromisoformat(last_sync.replace("Z", "+00:00"))
                now = datetime.now(timezone.utc)
                lag_min = (now - last_dt).total_seconds() / 60
                if lag_min > lag_threshold:
                    lagging.append({"name": c.get("schema", c["id"]), "lag_minutes": round(lag_min, 1)})
            except Exception:
                pass

    if lagging:
        for item in lagging:
            print(f"FIVETRAN_LAG | {item['name']} | {item['lag_minutes']}min")
    else:
        print(f"FIVETRAN_OK | All {len(connectors)} connectors within {lag_threshold}min threshold")

except ImportError:
    print("requests library not available — install via pip install requests")
except Exception as e:
    print(f"FIVETRAN_ERROR | {e}")
PYEOF
}

# ── Summary Report ────────────────────────────────────────────────────────────
main() {
    log "INFO" "=== Replication check starting ==="
    check_pg_replication
    check_fivetran_lag
    log "INFO" "=== Replication check complete ==="
}

main "$@"
