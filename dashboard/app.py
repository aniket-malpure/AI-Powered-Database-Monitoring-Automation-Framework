"""
Real-Time Database Monitoring Dashboard
Flask app serving a live HTML dashboard with auto-refresh.
Aggregates data from HealthMonitor, FivetranMonitor, and recovery logs.
"""

import json
import logging
import threading
from datetime import datetime

from flask import Flask, jsonify, render_template_string
from flask_cors import CORS

from monitoring.health_check import HealthMonitor
from monitoring.alert_manager import AlertManager
from automation.fivetran_monitor import FivetranMonitor
from automation.recovery_handler import DatabaseRecoveryHandler

logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)

# ── Initialize services ───────────────────────────────────────────────────────
CONFIG_PATH = "config/config.yaml"
_health_monitor = HealthMonitor(CONFIG_PATH)
_alert_manager = AlertManager(CONFIG_PATH)
_fivetran_monitor = FivetranMonitor(CONFIG_PATH, alert_manager=_alert_manager)
_recovery_handler = DatabaseRecoveryHandler(CONFIG_PATH)

def _start_background_monitors():
    """Start health + Fivetran monitors in daemon threads."""
    t1 = threading.Thread(
        target=_health_monitor.run_forever,
        kwargs={"interval_seconds": 30},
        daemon=True,
        name="health-monitor",
    )
    t2 = threading.Thread(
        target=_fivetran_monitor.run_forever,
        daemon=True,
        name="fivetran-monitor",
    )
    t1.start()
    t2.start()
    logger.info("Background monitors started")

# ── API Endpoints ─────────────────────────────────────────────────────────────

@app.route("/api/health")
def api_health():
    return jsonify(_health_monitor.get_latest())

@app.route("/api/summary")
def api_summary():
    return jsonify(_health_monitor.get_summary())

@app.route("/api/fivetran")
def api_fivetran():
    statuses = _fivetran_monitor.check_all()
    return jsonify([
        {
            "connector_name": s.connector_name,
            "connector_type": s.connector_type,
            "sync_state": s.sync_state,
            "is_failing": s.is_failing,
            "lag_minutes": s.lag_minutes,
            "last_sync_utc": s.last_sync_utc,
            "error_message": s.error_message,
        }
        for s in statuses
    ])

@app.route("/api/recovery-log")
def api_recovery_log():
    return jsonify(_recovery_handler.get_recovery_log())

@app.route("/api/ping")
def api_ping():
    return jsonify({"status": "ok", "timestamp": datetime.utcnow().isoformat()})

# ── Dashboard HTML ────────────────────────────────────────────────────────────

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>DB Monitoring Dashboard</title>
<style>
  :root {
    --bg: #0d1117;
    --surface: #161b22;
    --border: #21262d;
    --text: #e6edf3;
    --muted: #7d8590;
    --green: #3fb950;
    --yellow: #d29922;
    --red: #f85149;
    --blue: #58a6ff;
    --purple: #bc8cff;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { background: var(--bg); color: var(--text); font-family: 'SF Mono', 'Fira Code', monospace; font-size: 13px; }
  header {
    background: var(--surface);
    border-bottom: 1px solid var(--border);
    padding: 16px 24px;
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  header h1 { font-size: 15px; font-weight: 600; letter-spacing: 0.05em; color: var(--blue); }
  #last-updated { color: var(--muted); font-size: 11px; }
  .container { padding: 24px; max-width: 1400px; margin: 0 auto; }
  .summary-bar {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 12px;
    margin-bottom: 24px;
  }
  .summary-card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 16px;
  }
  .summary-card .label { color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.1em; margin-bottom: 8px; }
  .summary-card .value { font-size: 28px; font-weight: 700; }
  .healthy  { color: var(--green); }
  .degraded { color: var(--yellow); }
  .critical, .down { color: var(--red); }
  .info { color: var(--blue); }

  h2 { font-size: 12px; text-transform: uppercase; letter-spacing: 0.12em; color: var(--muted); margin-bottom: 12px; }

  .db-grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(320px, 1fr));
    gap: 12px;
    margin-bottom: 32px;
  }
  .db-card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 16px;
    border-left: 3px solid var(--border);
  }
  .db-card.healthy  { border-left-color: var(--green); }
  .db-card.degraded { border-left-color: var(--yellow); }
  .db-card.down     { border-left-color: var(--red); }

  .db-card-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; }
  .db-name { font-weight: 600; }
  .db-type { color: var(--muted); font-size: 11px; }
  .status-badge {
    font-size: 10px;
    font-weight: 600;
    padding: 2px 8px;
    border-radius: 3px;
    text-transform: uppercase;
    letter-spacing: 0.08em;
  }
  .badge-healthy  { background: rgba(63,185,80,0.15); color: var(--green); }
  .badge-degraded { background: rgba(210,153,34,0.15); color: var(--yellow); }
  .badge-down     { background: rgba(248,81,73,0.15);  color: var(--red); }

  .metrics { display: grid; grid-template-columns: 1fr 1fr; gap: 6px 16px; }
  .metric-row { display: flex; justify-content: space-between; padding: 3px 0; border-bottom: 1px solid var(--border); }
  .metric-label { color: var(--muted); }
  .metric-value { font-weight: 500; }

  .progress-bar {
    height: 4px;
    background: var(--border);
    border-radius: 2px;
    margin-top: 8px;
    overflow: hidden;
  }
  .progress-fill {
    height: 100%;
    border-radius: 2px;
    transition: width 0.5s ease;
  }

  table { width: 100%; border-collapse: collapse; margin-bottom: 32px; }
  th { text-align: left; color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.1em; padding: 8px 12px; border-bottom: 1px solid var(--border); }
  td { padding: 10px 12px; border-bottom: 1px solid var(--border); vertical-align: middle; }
  tr:hover td { background: rgba(255,255,255,0.02); }
  .pulse { animation: pulse 2s infinite; }
  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:0.4} }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; }
  .dot-green  { background: var(--green); }
  .dot-yellow { background: var(--yellow); }
  .dot-red    { background: var(--red); box-shadow: 0 0 6px var(--red); }

  #error-banner {
    display: none;
    background: rgba(248,81,73,0.1);
    border: 1px solid var(--red);
    border-radius: 4px;
    padding: 10px 16px;
    color: var(--red);
    margin-bottom: 16px;
  }
</style>
</head>
<body>
<header>
  <h1>⬡ AI-DB Monitoring Dashboard</h1>
  <span id="last-updated">Loading...</span>
</header>

<div class="container">
  <div id="error-banner"></div>

  <div class="summary-bar" id="summary-bar">
    <div class="summary-card"><div class="label">Total DBs</div><div class="value info" id="s-total">—</div></div>
    <div class="summary-card"><div class="label">Healthy</div><div class="value healthy" id="s-healthy">—</div></div>
    <div class="summary-card"><div class="label">Degraded</div><div class="value degraded" id="s-degraded">—</div></div>
    <div class="summary-card"><div class="label">Down</div><div class="value down" id="s-down">—</div></div>
  </div>

  <h2>Database Health</h2>
  <div class="db-grid" id="db-grid">
    <div style="color:var(--muted);padding:24px">Loading database health...</div>
  </div>

  <h2>Fivetran Connectors</h2>
  <table id="fivetran-table">
    <thead><tr>
      <th>Connector</th><th>Type</th><th>State</th><th>Lag</th><th>Last Sync</th><th>Error</th>
    </tr></thead>
    <tbody id="fivetran-tbody">
      <tr><td colspan="6" style="color:var(--muted)">Loading...</td></tr>
    </tbody>
  </table>

  <h2>Recovery Log</h2>
  <table id="recovery-table">
    <thead><tr>
      <th>Time</th><th>Database</th><th>Action</th><th>Result</th><th>Message</th>
    </tr></thead>
    <tbody id="recovery-tbody">
      <tr><td colspan="5" style="color:var(--muted)">No recovery actions yet</td></tr>
    </tbody>
  </table>
</div>

<script>
const REFRESH_MS = 10000;

function statusColor(s) {
  if (!s) return 'var(--muted)';
  if (s === 'healthy' || s === 'syncing') return 'var(--green)';
  if (s === 'degraded' || s === 'paused') return 'var(--yellow)';
  return 'var(--red)';
}

function dotClass(s) {
  if (s === 'healthy' || s === 'syncing') return 'dot-green';
  if (s === 'degraded' || s === 'paused') return 'dot-yellow';
  return 'dot-red';
}

function fmt(v, unit='') {
  if (v === null || v === undefined) return '<span style="color:var(--muted)">N/A</span>';
  return `<span>${typeof v === 'number' ? v.toLocaleString() : v}${unit}</span>`;
}

function barColor(pct) {
  if (pct > 90) return 'var(--red)';
  if (pct > 75) return 'var(--yellow)';
  return 'var(--green)';
}

async function fetchJSON(url) {
  const resp = await fetch(url);
  if (!resp.ok) throw new Error(`${url} → ${resp.status}`);
  return resp.json();
}

async function refreshSummary() {
  const data = await fetchJSON('/api/summary');
  document.getElementById('s-total').textContent = data.total_databases ?? '—';
  document.getElementById('s-healthy').textContent = data.healthy ?? '—';
  document.getElementById('s-degraded').textContent = data.degraded ?? '—';
  document.getElementById('s-down').textContent = data.down ?? '—';
}

async function refreshDBHealth() {
  const data = await fetchJSON('/api/health');
  const grid = document.getElementById('db-grid');
  const entries = Object.values(data);
  if (!entries.length) { grid.innerHTML = '<div style="color:var(--muted);padding:24px">No databases configured</div>'; return; }

  grid.innerHTML = entries.map(db => {
    const connPct = db.connection_pct ?? 0;
    const statusClass = db.status === 'healthy' ? 'healthy' : db.status === 'degraded' ? 'degraded' : 'down';
    const badgeClass = `badge-${statusClass}`;
    return `
    <div class="db-card ${statusClass}">
      <div class="db-card-header">
        <div>
          <div class="db-name"><span class="dot ${dotClass(db.status)}"></span>${db.db_name}</div>
          <div class="db-type">${db.db_type.toUpperCase()}</div>
        </div>
        <span class="status-badge ${badgeClass}">${db.status}</span>
      </div>
      <div class="metrics">
        <div class="metric-row"><span class="metric-label">Response</span><span class="metric-value">${db.response_time_ms ? db.response_time_ms.toFixed(0)+'ms' : 'N/A'}</span></div>
        <div class="metric-row"><span class="metric-label">Connections</span><span class="metric-value" style="color:${barColor(connPct)}">${db.active_connections ?? 0} / ${db.max_connections ?? '?'}</span></div>
        <div class="metric-row"><span class="metric-label">Slow Queries</span><span class="metric-value" style="color:${(db.slow_queries??0)>3?'var(--red)':'inherit'}">${db.slow_queries ?? 0}</span></div>
        <div class="metric-row"><span class="metric-label">Longest Query</span><span class="metric-value">${db.longest_query_ms ? (db.longest_query_ms/1000).toFixed(1)+'s' : '0s'}</span></div>
        <div class="metric-row"><span class="metric-label">Repl. Lag</span><span class="metric-value">${db.replication_lag_seconds != null ? db.replication_lag_seconds.toFixed(0)+'s' : '—'}</span></div>
        <div class="metric-row"><span class="metric-label">Pool %</span><span class="metric-value" style="color:${barColor(connPct)}">${connPct.toFixed(1)}%</span></div>
      </div>
      <div class="progress-bar">
        <div class="progress-fill" style="width:${Math.min(connPct,100)}%;background:${barColor(connPct)}"></div>
      </div>
      ${db.error ? `<div style="color:var(--red);margin-top:8px;font-size:11px">⚠ ${db.error}</div>` : ''}
    </div>`;
  }).join('');
}

async function refreshFivetran() {
  const data = await fetchJSON('/api/fivetran');
  const tbody = document.getElementById('fivetran-tbody');
  if (!data.length) { tbody.innerHTML = '<tr><td colspan="6" style="color:var(--muted)">No connectors</td></tr>'; return; }
  tbody.innerHTML = data.map(c => {
    const lagColor = (c.lag_minutes ?? 0) > 15 ? 'var(--red)' : (c.lag_minutes ?? 0) > 5 ? 'var(--yellow)' : 'var(--green)';
    const stateColor = statusColor(c.sync_state);
    return `<tr>
      <td><span class="dot ${dotClass(c.is_failing ? 'down' : c.sync_state)}"></span>${c.connector_name}</td>
      <td style="color:var(--muted)">${c.connector_type}</td>
      <td style="color:${stateColor}">${c.sync_state}</td>
      <td style="color:${lagColor}">${c.lag_minutes != null ? c.lag_minutes.toFixed(1)+'m' : '—'}</td>
      <td style="color:var(--muted)">${c.last_sync_utc ? new Date(c.last_sync_utc).toLocaleTimeString() : '—'}</td>
      <td style="color:var(--red);font-size:11px">${c.error_message ? c.error_message.slice(0,60)+'…' : ''}</td>
    </tr>`;
  }).join('');
}

async function refreshRecoveryLog() {
  const data = await fetchJSON('/api/recovery-log');
  const tbody = document.getElementById('recovery-tbody');
  if (!data.length) { tbody.innerHTML = '<tr><td colspan="5" style="color:var(--muted)">No recovery actions yet</td></tr>'; return; }
  tbody.innerHTML = data.slice(-20).reverse().map(r => {
    const resultColor = r.success ? 'var(--green)' : 'var(--red)';
    return `<tr>
      <td style="color:var(--muted)">${new Date(r.executed_at).toLocaleTimeString()}</td>
      <td>${r.db_type}/${r.db_name}</td>
      <td style="color:var(--blue)">${r.action}</td>
      <td style="color:${resultColor}">${r.success ? '✓ OK' : '✗ FAILED'}</td>
      <td style="color:var(--muted);font-size:11px">${(r.message||'').slice(0,80)}</td>
    </tr>`;
  }).join('');
}

async function refresh() {
  const errBanner = document.getElementById('error-banner');
  try {
    await Promise.all([refreshSummary(), refreshDBHealth(), refreshFivetran(), refreshRecoveryLog()]);
    errBanner.style.display = 'none';
    document.getElementById('last-updated').textContent = 'Updated: ' + new Date().toLocaleTimeString();
  } catch(e) {
    errBanner.style.display = 'block';
    errBanner.textContent = '⚠ API error: ' + e.message;
  }
}

refresh();
setInterval(refresh, REFRESH_MS);
</script>
</body>
</html>"""


@app.route("/")
def dashboard():
    return render_template_string(DASHBOARD_HTML)


# ── Entry Point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    import yaml
    with open(CONFIG_PATH) as f:
        cfg = yaml.safe_load(f)

    dash_cfg = cfg.get("dashboard", {})
    host = dash_cfg.get("host", "0.0.0.0")
    port = dash_cfg.get("port", 5000)

    _start_background_monitors()

    print(f"\n  🖥  Dashboard: http://localhost:{port}")
    print(f"  📊 API:        http://localhost:{port}/api/summary\n")

    app.run(host=host, port=port, debug=False, threaded=True)
