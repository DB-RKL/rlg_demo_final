"""
Royal London Group - GA4 Analytics App
FastAPI backend serving ISA journey analytics and churn risk data.
"""

import os
import time
import json
from datetime import date, datetime
from typing import Optional

from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


CATALOG = os.getenv("DATABRICKS_CATALOG", "serverless_stable_k8nyi6_catalog")
SCHEMA = os.getenv("DATABRICKS_SCHEMA", "ga4_analytics")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "834cba28aab1fc12")

# Lakebase config
PG_HOST = os.getenv("LAKEBASE_HOST", "ep-fragrant-dawn-d2ekn5p9.database.us-east-1.cloud.databricks.com")
PG_DB = os.getenv("LAKEBASE_DB", "royal_london_app")
PG_PORT = 5432
USE_LAKEBASE = os.getenv("USE_LAKEBASE", "true").lower() == "true"
LAKEBASE_INSTANCE = os.getenv("LAKEBASE_INSTANCE", "rlg-lakebase")

w = WorkspaceClient()


def _convert_value(val):
    """Convert string values from Statement Execution API to proper Python types."""
    if val is None:
        return None
    if isinstance(val, str):
        if val == "":
            return None
        try:
            if "." in val:
                return float(val)
            return int(val)
        except ValueError:
            return val
    return val


_pg_token_cache = {"token": None, "expires": 0}

def _get_pg_token():
    """Get a Lakebase database credential JWT token via the Postgres credential API."""
    now = time.time()
    if _pg_token_cache["token"] and now < _pg_token_cache["expires"]:
        return _pg_token_cache["token"]
    try:
        endpoint_name = f"projects/{LAKEBASE_INSTANCE}/branches/production/endpoints/primary"
        cred = w.postgres.generate_database_credential(endpoint=endpoint_name)
        _pg_token_cache["token"] = cred.token
        _pg_token_cache["expires"] = now + 1800  # cache for 30 min
        return cred.token
    except Exception as e:
        print(f"Failed to get Lakebase credential: {e}")
        return None


def execute_query_lakebase(query: str) -> list[dict]:
    """Execute SQL via Lakebase Postgres for low-latency reads."""
    import psycopg2
    token = _get_pg_token()
    if not token:
        raise Exception("No Lakebase token")

    email = "app-service-principal"
    try:
        # Get the SP's application ID for Lakebase auth
        me = w.current_user.me()
        email = me.user_name or me.display_name or "app-service-principal"
    except Exception:
        pass

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=email, password=token, sslmode="require",
        connect_timeout=5,
    )
    cur = conn.cursor()
    cur.execute(query)
    columns = [desc[0] for desc in cur.description]
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return [dict(zip(columns, [_convert_value(v) for v in row])) for row in rows]


def execute_query_warehouse(query: str) -> list[dict]:
    """Execute SQL via Databricks SQL Warehouse."""
    response = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        statement=query,
        wait_timeout="50s",
    )

    state_str = str(response.status.state)
    if "SUCCEEDED" not in state_str:
        print(f"Query failed: {state_str} - {response.status.error}")
        return []

    if not response.manifest or not response.manifest.schema:
        return []

    columns = [col.name for col in response.manifest.schema.columns]
    rows = response.result.data_array if response.result and response.result.data_array else []
    return [dict(zip(columns, [_convert_value(v) for v in row])) for row in rows]


def execute_query(query: str, prefer_lakebase: bool = False) -> list[dict]:
    """Execute SQL - tries Lakebase first for speed, falls back to warehouse."""
    if USE_LAKEBASE and prefer_lakebase:
        pg_query = query.replace(f"{CATALOG}.{SCHEMA}.", "")
        # Fix Spark-specific syntax for Postgres
        pg_query = pg_query.replace("CAST(", "CAST(").replace("AS STRING)", "AS VARCHAR)")
        try:
            return execute_query_lakebase(pg_query)
        except Exception as e:
            print(f"Lakebase failed ({e}), falling back to warehouse")
    # Ensure Spark syntax for warehouse
    wh_query = query.replace("AS VARCHAR)", "AS STRING)")
    return execute_query_warehouse(wh_query)


app = FastAPI(title="Royal London GA4 Analytics", version="1.0.0")


@app.get("/", response_class=HTMLResponse)
async def index():
    return """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Royal London - Customer Intelligence Platform</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
    <style>
        :root {
            --rl-navy: #002A5C;
            --rl-navy-light: #003D7A;
            --rl-navy-dark: #001D3D;
            --rl-gold: #C4A265;
            --rl-gold-light: #D4B87A;
            --rl-gold-pale: #F5EFE0;
            --rl-white: #FFFFFF;
            --rl-grey-50: #F8F9FA;
            --rl-grey-100: #F0F1F3;
            --rl-grey-200: #E2E4E8;
            --rl-grey-500: #6B7280;
            --rl-grey-700: #374151;
            --rl-red: #DC2626;
            --rl-amber: #D97706;
            --rl-green: #059669;
        }
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif; background: var(--rl-grey-50); color: var(--rl-grey-700); }

        /* Header - Royal London branded */
        .header { background: var(--rl-navy); color: white; padding: 0; }
        .header-top { display: flex; align-items: center; justify-content: space-between; padding: 16px 32px; border-bottom: 3px solid var(--rl-gold); }
        .header-logo { display: flex; align-items: center; gap: 16px; }
        .header-logo .logo-mark { width: 44px; height: 44px; display: flex; align-items: center; justify-content: center; }
        .header-logo h1 { font-size: 22px; font-weight: 600; letter-spacing: -0.3px; }
        .header-logo .subtitle { font-size: 12px; opacity: 0.7; margin-top: 2px; letter-spacing: 0.5px; text-transform: uppercase; }
        .header-meta { text-align: right; font-size: 12px; opacity: 0.7; }
        .header-meta .env { background: rgba(196,162,101,0.2); color: var(--rl-gold-light); padding: 4px 10px; border-radius: 4px; font-size: 11px; font-weight: 500; }

        /* Navigation */
        .nav { background: var(--rl-navy-dark); padding: 0 32px; display: flex; gap: 0; }
        .nav-item { padding: 12px 24px; color: rgba(255,255,255,0.65); font-size: 13px; font-weight: 500; cursor: pointer; border-bottom: 2px solid transparent; transition: all 0.2s; letter-spacing: 0.3px; }
        .nav-item:hover { color: white; background: rgba(255,255,255,0.05); }
        .nav-item.active { color: var(--rl-gold); border-bottom-color: var(--rl-gold); }

        /* Content */
        .container { max-width: 1440px; margin: 0 auto; padding: 24px 32px; }
        .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 16px; margin-bottom: 24px; }
        .card { background: white; border-radius: 8px; padding: 20px; box-shadow: 0 1px 3px rgba(0,0,0,0.06); border: 1px solid var(--rl-grey-200); }
        .card h3 { font-size: 11px; color: var(--rl-grey-500); text-transform: uppercase; letter-spacing: 0.8px; margin-bottom: 8px; font-weight: 600; }
        .card .value { font-size: 32px; font-weight: 700; color: var(--rl-navy); line-height: 1.1; }
        .card .value.gold { color: var(--rl-gold); }
        .card .sub { font-size: 12px; color: var(--rl-grey-500); margin-top: 4px; }

        .panel { background: white; border-radius: 8px; padding: 24px; box-shadow: 0 1px 3px rgba(0,0,0,0.06); border: 1px solid var(--rl-grey-200); margin-bottom: 24px; }
        .panel-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; }
        .panel h2 { font-size: 16px; font-weight: 600; color: var(--rl-navy); }

        /* Table */
        table { width: 100%; border-collapse: collapse; }
        th { text-align: left; padding: 10px 14px; background: var(--rl-grey-50); font-size: 11px; text-transform: uppercase; color: var(--rl-grey-500); letter-spacing: 0.5px; font-weight: 600; border-bottom: 2px solid var(--rl-grey-200); }
        td { padding: 10px 14px; border-bottom: 1px solid var(--rl-grey-100); font-size: 13px; }
        tr:hover { background: var(--rl-gold-pale); }

        /* Badges */
        .badge { display: inline-block; padding: 3px 10px; border-radius: 10px; font-size: 11px; font-weight: 600; }
        .badge.high { background: #FEE2E2; color: var(--rl-red); }
        .badge.medium { background: #FEF3C7; color: var(--rl-amber); }
        .badge.low { background: #D1FAE5; color: var(--rl-green); }
        .badge.new { background: #FEE2E2; color: var(--rl-red); }

        /* Funnel */
        .funnel-row { display: flex; align-items: center; margin: 5px 0; }
        .funnel-label { width: 150px; font-size: 12px; font-weight: 500; color: var(--rl-grey-700); flex-shrink: 0; }
        .funnel-bar { flex: 1; height: 28px; background: var(--rl-grey-100); border-radius: 4px; overflow: hidden; }
        .funnel-fill { height: 100%; background: linear-gradient(90deg, var(--rl-navy), var(--rl-navy-light)); border-radius: 4px; display: flex; align-items: center; padding: 0 10px; color: white; font-size: 12px; font-weight: 600; min-width: 50px; transition: width 0.6s ease; }
        .funnel-pct { width: 55px; text-align: right; font-size: 12px; color: var(--rl-grey-500); font-weight: 500; flex-shrink: 0; margin-left: 8px; }

        /* Misc */
        .section { display: none; }
        .section.active { display: block; }
        .loading { text-align: center; padding: 40px; color: var(--rl-grey-500); font-size: 14px; }
        .btn { border: none; padding: 7px 14px; border-radius: 6px; cursor: pointer; font-size: 12px; font-weight: 500; transition: all 0.15s; }
        .btn-primary { background: var(--rl-navy); color: white; }
        .btn-primary:hover { background: var(--rl-navy-light); }
        .btn-gold { background: var(--rl-gold); color: var(--rl-navy); }
        .btn-gold:hover { background: var(--rl-gold-light); }
        .powered-by { text-align: center; padding: 24px; font-size: 11px; color: var(--rl-grey-500); }
        .powered-by img { height: 16px; vertical-align: middle; margin-left: 4px; }
        .alert-banner { background: #FEF3C7; border: 1px solid #F59E0B; border-radius: 8px; padding: 12px 16px; margin-bottom: 16px; display: flex; align-items: center; gap: 10px; font-size: 13px; color: #92400E; }
        .alert-banner .dot { width: 8px; height: 8px; background: #F59E0B; border-radius: 50%; animation: pulse 2s infinite; }
        @keyframes pulse { 0%,100% { opacity: 1; } 50% { opacity: 0.4; } }
        .insight-card { background: var(--rl-gold-pale); border-left: 4px solid var(--rl-gold); border-radius: 6px; padding: 14px 16px; margin-bottom: 12px; }
        .insight-card h4 { font-size: 14px; color: var(--rl-navy); margin-bottom: 6px; }
        .insight-card p { font-size: 13px; color: var(--rl-grey-700); line-height: 1.5; }
        .insight-card .tag { display: inline-block; font-size: 11px; padding: 2px 8px; border-radius: 4px; margin-right: 4px; margin-top: 6px; }
        .insight-card .tag.action { background: #DBEAFE; color: #1E40AF; }
        .insight-card .tag.reason { background: #FEE2E2; color: #991B1B; }
        .insight-card .tag.opportunity { background: #D1FAE5; color: #065F46; }
        .insight-stream { white-space: pre-wrap; font-family: 'Inter', sans-serif; font-size: 13px; line-height: 1.7; color: var(--rl-grey-700); }
        .insight-stream h3, .insight-stream h4 { color: var(--rl-navy); margin: 16px 0 8px 0; }
        .insight-stream strong { color: var(--rl-navy); }
        .insight-stream ul { margin: 8px 0 8px 20px; }
        .insight-stream li { margin-bottom: 4px; }
        .generating { display: inline-block; width: 6px; height: 6px; background: var(--rl-gold); border-radius: 50%; animation: pulse 1s infinite; margin-left: 6px; vertical-align: middle; }

        /* Genie Chat Overlay */
        .genie-fab { position: fixed; bottom: 24px; right: 24px; width: 56px; height: 56px; border-radius: 50%; background: var(--rl-navy); color: white; border: none; cursor: pointer; box-shadow: 0 4px 16px rgba(0,0,0,0.2); display: flex; align-items: center; justify-content: center; font-size: 24px; z-index: 1000; transition: transform 0.2s; }
        .genie-fab:hover { transform: scale(1.1); background: var(--rl-navy-light); }
        .genie-panel { position: fixed; bottom: 90px; right: 24px; width: 420px; max-height: 600px; background: white; border-radius: 12px; box-shadow: 0 8px 32px rgba(0,0,0,0.15); z-index: 1000; display: none; flex-direction: column; overflow: hidden; border: 1px solid var(--rl-grey-200); }
        .genie-panel.open { display: flex; }
        .genie-header { background: var(--rl-navy); color: white; padding: 14px 16px; display: flex; justify-content: space-between; align-items: center; }
        .genie-header h3 { font-size: 14px; font-weight: 600; }
        .genie-header select { background: var(--rl-navy-light); color: white; border: 1px solid rgba(255,255,255,0.2); border-radius: 4px; padding: 4px 8px; font-size: 11px; cursor: pointer; }
        .genie-messages { flex: 1; overflow-y: auto; padding: 16px; max-height: 420px; }
        .genie-msg { margin-bottom: 14px; }
        .genie-msg.user { text-align: right; }
        .genie-msg.user .bubble { background: var(--rl-navy); color: white; display: inline-block; padding: 8px 14px; border-radius: 12px 12px 0 12px; max-width: 85%; font-size: 13px; text-align: left; }
        .genie-msg.assistant .bubble { background: var(--rl-grey-50); border: 1px solid var(--rl-grey-200); display: inline-block; padding: 10px 14px; border-radius: 12px 12px 12px 0; max-width: 90%; font-size: 13px; text-align: left; }
        .genie-msg .status { font-size: 11px; color: var(--rl-grey-500); margin-top: 4px; }
        .genie-sql-toggle { font-size: 11px; color: var(--rl-gold); cursor: pointer; margin-top: 6px; display: inline-block; }
        .genie-sql-toggle:hover { text-decoration: underline; }
        .genie-sql { display: none; margin-top: 6px; background: var(--rl-navy-dark); color: #e0e0e0; padding: 10px; border-radius: 6px; font-family: monospace; font-size: 11px; white-space: pre-wrap; overflow-x: auto; max-height: 200px; }
        .genie-sql.open { display: block; }
        .genie-input { display: flex; border-top: 1px solid var(--rl-grey-200); padding: 10px; gap: 8px; }
        .genie-input input { flex: 1; border: 1px solid var(--rl-grey-200); border-radius: 8px; padding: 10px 14px; font-size: 13px; outline: none; }
        .genie-input input:focus { border-color: var(--rl-navy); }
        .genie-input button { background: var(--rl-gold); color: var(--rl-navy); border: none; border-radius: 8px; padding: 10px 16px; font-weight: 600; font-size: 13px; cursor: pointer; }
        .genie-input button:disabled { opacity: 0.5; cursor: not-allowed; }
        .genie-typing { display: flex; align-items: center; gap: 6px; padding: 4px 0; }
        .genie-typing .dot { width: 6px; height: 6px; background: var(--rl-grey-500); border-radius: 50%; animation: pulse 1s infinite; }
        .genie-typing .dot:nth-child(2) { animation-delay: 0.2s; }
        .genie-typing .dot:nth-child(3) { animation-delay: 0.4s; }
        .genie-result-table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 11px; }
        .genie-result-table th { background: var(--rl-grey-100); padding: 6px 8px; text-align: left; font-weight: 600; }
        .genie-result-table td { padding: 5px 8px; border-bottom: 1px solid var(--rl-grey-100); }
        .stage-detail { margin-top: 16px; border: 1px solid var(--rl-gold); border-radius: 8px; overflow: hidden; display: none; }
        .stage-detail.open { display: block; }
        .stage-detail-header { background: var(--rl-gold-pale); padding: 12px 16px; display: flex; justify-content: space-between; align-items: center; }
        .stage-detail-header h3 { font-size: 14px; color: var(--rl-navy); }
        .stage-detail-header .close-btn { background: none; border: none; font-size: 18px; cursor: pointer; color: var(--rl-grey-500); }
        .stage-detail-body { padding: 12px 16px; max-height: 350px; overflow-y: auto; }
    </style>
</head>
<body>
    <div class="header">
        <div class="header-top">
            <div class="header-logo">
                <img src="https://www.royallondon.com/dist/assets/images/logos/rl-logo-landscape.svg" alt="Royal London" style="height:40px;filter:brightness(0) invert(1)">
                <div style="margin-left:4px">
                    <div class="subtitle">Customer Intelligence Platform</div>
                </div>
            </div>
            <div class="header-meta"></div>
        </div>
        <div class="nav">
            <div class="nav-item active" onclick="showSection('isa')">ISA Journey Analytics</div>
            <div class="nav-item" onclick="showSection('churn')">Churn Prevention</div>
            <div class="nav-item" onclick="showSection('alerts')">Contact Centre Alerts</div>
        </div>
    </div>
    <div class="container">
        <!-- ISA Journey Section -->
        <div id="isa-section" class="section active">
            <div class="grid" id="isa-kpis"></div>
            <div class="panel">
                <div class="panel-header">
                    <h2>Stocks & Shares ISA Application Funnel</h2>
                    <span style="font-size:12px;color:var(--rl-grey-500)">Tax Year 2025/26</span>
                </div>
                <div id="funnel-chart"></div>
                <div class="stage-detail" id="stage-detail">
                    <div class="stage-detail-header">
                        <h3 id="stage-detail-title">Stage Details</h3>
                        <button class="close-btn" onclick="document.getElementById('stage-detail').classList.remove('open')">&times;</button>
                    </div>
                    <div class="stage-detail-body" id="stage-detail-body">Loading...</div>
                </div>
            </div>
            <div class="panel">
                <div class="panel-header">
                    <h2>Daily ISA Performance</h2>
                    <button class="btn btn-primary" onclick="loadISAMetrics()">Refresh</button>
                </div>
                <div id="isa-metrics-table" class="loading">Loading ISA metrics...</div>
            </div>
            <div class="panel">
                <div class="panel-header">
                    <h2>AI Funnel Recommendations</h2>
                    <button class="btn btn-gold" onclick="loadFunnelInsights()" id="funnel-insights-btn">Analyse Funnel</button>
                </div>
                <div id="funnel-insights" style="font-size:13px;color:var(--rl-grey-500)">Click "Analyse Funnel" for AI-powered drop-off analysis and optimisation recommendations.</div>
            </div>
        </div>

        <!-- Churn Section -->
        <div id="churn-section" class="section">
            <div class="grid" id="churn-kpis"></div>
            <div class="panel">
                <div class="panel-header">
                    <h2>Members At Risk of Leaving</h2>
                    <button class="btn btn-primary" onclick="loadChurnData()">Refresh</button>
                </div>
                <p style="font-size:13px;color:var(--rl-grey-500);margin-bottom:12px">Combined signals from website behaviour, call centre transcripts, and account activity. As a mutual, every member matters.</p>
                <div id="churn-table" class="loading">Loading member risk data...</div>
                <div class="stage-detail" id="member-detail">
                    <div class="stage-detail-header">
                        <h3 id="member-detail-title">Member Details</h3>
                        <button class="close-btn" onclick="document.getElementById('member-detail').classList.remove('open')">&times;</button>
                    </div>
                    <div class="stage-detail-body" id="member-detail-body">Loading...</div>
                </div>
            </div>
        </div>

        </div>

        <!-- Alerts Section -->
        <div id="alerts-section" class="section">
            <div id="alert-banner-area"></div>
            <div class="grid" id="alert-kpis"></div>
            <div class="panel">
                <div class="panel-header">
                    <h2>Active Member Retention Alerts</h2>
                    <button class="btn btn-gold" onclick="loadAlerts()">Refresh</button>
                </div>
                <p style="font-size:13px;color:var(--rl-grey-500);margin-bottom:12px">Proactive alerts for the Edinburgh & Wilmslow contact centres. Each alert includes recommended retention actions.</p>
                <div id="alerts-table" class="loading">Loading alerts...</div>
            </div>
        </div>
    <!-- Genie Chat FAB -->
    <button class="genie-fab" onclick="toggleGenie()" title="Ask AI Assistant">&#x2728;</button>

    <!-- Genie Chat Panel -->
    <div class="genie-panel" id="genie-panel">
        <div class="genie-header">
            <h3>AI Data Assistant</h3>
            <div style="display:flex;gap:6px;align-items:center">
                <select id="genie-space-select" onchange="onGenieSpaceChange()">
                    <option value="ISA_SPACE_ID">ISA Journey</option>
                    <option value="CHURN_SPACE_ID">Churn Prevention</option>
                </select>
                <button onclick="resetGenieChat()" style="background:none;border:1px solid rgba(255,255,255,0.3);color:white;border-radius:4px;padding:4px 8px;cursor:pointer;font-size:11px" title="Clear chat">New Chat</button>
            </div>
        </div>
        <div class="genie-messages" id="genie-messages"></div>
        <div class="genie-input">
            <input type="text" id="genie-input" placeholder="Ask about your data..." onkeydown="if(event.key==='Enter')sendGenieMessage()">
            <button onclick="sendGenieMessage()" id="genie-send-btn">Ask</button>
        </div>
    </div>

        <div class="powered-by">Royal London Customer Intelligence Platform &middot; Powered by Databricks Lakehouse &middot; Data: Google Analytics 4</div>
    </div>

    <script>
        function showSection(name) {
            document.querySelectorAll('.section').forEach(s => s.classList.remove('active'));
            document.querySelectorAll('.nav-item').forEach(t => t.classList.remove('active'));
            document.getElementById(name + '-section').classList.add('active');
            event.target.classList.add('active');
            if (name === 'isa') { loadISAData(); document.getElementById('genie-space-select').value = 'ISA_SPACE_ID'; }
            if (name === 'churn') { loadChurnData(); document.getElementById('genie-space-select').value = 'CHURN_SPACE_ID'; }
            if (name === 'alerts') { loadAlerts(); document.getElementById('genie-space-select').value = 'CHURN_SPACE_ID'; }
            saveGenieMessages();
            currentGenieSpace = document.getElementById('genie-space-select').value;
            restoreGenieMessages();
        }

        async function fetchAPI(endpoint) {
            const res = await fetch('/api/' + endpoint);
            return res.json();
        }

        function fmt(n) {
            if (n == null) return '0';
            if (n >= 1000000) return (n/1000000).toFixed(1) + 'M';
            if (n >= 1000) return (n/1000).toFixed(1) + 'K';
            return n.toLocaleString();
        }

        async function loadMemberDetail(userId) {
            const panel = document.getElementById('member-detail');
            const title = document.getElementById('member-detail-title');
            const body = document.getElementById('member-detail-body');
            panel.classList.add('open');
            title.textContent = userId + ' - Member Profile';
            body.innerHTML = '<div class="loading">Loading member data...<span class="generating"></span></div>';
            panel.scrollIntoView({behavior:'smooth', block:'nearest'});

            try {
                const res = await fetch('/api/member/detail?user_id=' + encodeURIComponent(userId));
                const data = await res.json();

                let html = '';

                // Profile summary
                if (data.profile) {
                    const p = data.profile;
                    html += `<div class="insight-card" style="border-left-color:var(--rl-navy)">
                        <h4>Risk Profile</h4>
                        <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:12px;margin-top:8px;font-size:12px">
                            <div><strong>Risk Score:</strong> ${p.churn_risk_score}</div>
                            <div><strong>Risk Level:</strong> <span class="badge ${p.churn_risk_label}">${(p.churn_risk_label||'').toUpperCase()}</span></div>
                            <div><strong>Device:</strong> ${p.device_category_primary || '-'}</div>
                            <div><strong>Days Inactive:</strong> ${p.days_since_last_visit}</div>
                            <div><strong>Sessions (7d):</strong> ${p.sessions_last_7d}</div>
                            <div><strong>Sessions (30d):</strong> ${p.sessions_last_30d}</div>
                            <div><strong>Withdrawal Pages:</strong> ${p.withdrawal_pages_visited_30d > 0 ? '<span style="color:var(--rl-red)">'+p.withdrawal_pages_visited_30d+'</span>' : '0'}</div>
                            <div><strong>Complaint Pages:</strong> ${p.complaint_pages_visited_30d > 0 ? '<span style="color:var(--rl-red)">'+p.complaint_pages_visited_30d+'</span>' : '0'}</div>
                            <div><strong>Feature Date:</strong> ${p.feature_date || '-'}</div>
                        </div>
                    </div>`;
                }

                // Sessions
                if (data.sessions && data.sessions.length > 0) {
                    html += `<div class="insight-card"><h4>Recent Sessions (${data.sessions.length})</h4>
                        <table style="width:100%;border-collapse:collapse;font-size:11px;margin-top:6px">
                        <tr><th style="text-align:left;padding:4px 8px;background:var(--rl-grey-50);font-size:10px">Date</th><th style="text-align:left;padding:4px 8px;background:var(--rl-grey-50);font-size:10px">Duration</th><th style="text-align:left;padding:4px 8px;background:var(--rl-grey-50);font-size:10px">Pages</th><th style="text-align:left;padding:4px 8px;background:var(--rl-grey-50);font-size:10px">Device</th><th style="text-align:left;padding:4px 8px;background:var(--rl-grey-50);font-size:10px">Source</th><th style="text-align:left;padding:4px 8px;background:var(--rl-grey-50);font-size:10px">ISA Journey</th></tr>
                        ${data.sessions.map(s => `<tr style="border-bottom:1px solid var(--rl-grey-100)">
                            <td style="padding:4px 8px">${s.session_date || '-'}</td>
                            <td style="padding:4px 8px">${s.session_duration_seconds ? Math.round(s.session_duration_seconds) + 's' : '-'}</td>
                            <td style="padding:4px 8px">${s.page_views || '-'}</td>
                            <td style="padding:4px 8px">${s.device_category || '-'}</td>
                            <td style="padding:4px 8px">${s.traffic_source || '-'}</td>
                            <td style="padding:4px 8px">${s.is_isa_journey ? '<span style="color:var(--rl-green)">Yes</span>' : 'No'}</td>
                        </tr>`).join('')}
                        </table></div>`;
                } else {
                    html += '<div class="insight-card"><h4>Sessions</h4><p>No session data found.</p></div>';
                }

                // Call centre transcripts
                if (data.calls && data.calls.length > 0) {
                    html += `<div class="insight-card" style="border-left-color:var(--rl-amber)"><h4>Call Centre Transcripts (${data.calls.length})</h4>
                        ${data.calls.map(c => `<div style="border-bottom:1px solid var(--rl-grey-100);padding:8px 0;font-size:12px">
                            <div style="display:flex;justify-content:space-between;margin-bottom:4px">
                                <strong>${c.call_type}</strong>
                                <span style="color:var(--rl-grey-500)">${c.call_timestamp || ''}</span>
                            </div>
                            <p style="margin:4px 0">${c.summary || '-'}</p>
                            <div style="display:flex;gap:12px;font-size:11px;color:var(--rl-grey-500)">
                                <span>Sentiment: <strong style="color:${(c.sentiment_score||0) < 0 ? 'var(--rl-red)' : 'var(--rl-green)'}">${c.sentiment_score}</strong></span>
                                <span>Duration: ${c.call_duration_seconds ? Math.round(c.call_duration_seconds/60) + ' min' : '-'}</span>
                                <span>Status: ${c.resolution_status || '-'}</span>
                                ${c.mentions_leaving ? '<span style="color:var(--rl-red)">Mentions leaving</span>' : ''}
                                ${c.is_complaint ? '<span style="color:var(--rl-red)">Complaint</span>' : ''}
                            </div>
                        </div>`).join('')}
                    </div>`;
                } else {
                    html += '<div class="insight-card" style="border-left-color:var(--rl-amber)"><h4>Call Centre</h4><p>No call records found.</p></div>';
                }

                body.innerHTML = html;
            } catch(e) {
                body.innerHTML = '<p style="color:var(--rl-red)">Error: ' + e.message + '</p>';
            }
        }

        async function loadStageDetail(stage) {
            const panel = document.getElementById('stage-detail');
            const title = document.getElementById('stage-detail-title');
            const body = document.getElementById('stage-detail-body');
            panel.classList.add('open');
            title.textContent = stage + ' - Session Details';
            body.innerHTML = '<div class="loading">Loading records...<span class="generating"></span></div>';
            panel.scrollIntoView({behavior:'smooth', block:'nearest'});

            try {
                const res = await fetch('/api/isa/stage-detail?stage=' + encodeURIComponent(stage));
                const data = await res.json();
                if (!data.length) {
                    body.innerHTML = '<p style="color:var(--rl-grey-500)">No records found for this stage.</p>';
                    return;
                }
                const cols = Object.keys(data[0]);
                body.innerHTML = `<table style="width:100%;border-collapse:collapse;font-size:12px">
                    <tr>${cols.map(c => `<th style="text-align:left;padding:6px 10px;background:var(--rl-grey-50);font-size:11px;text-transform:uppercase;color:var(--rl-grey-500);border-bottom:2px solid var(--rl-grey-200)">${c}</th>`).join('')}</tr>
                    ${data.map(r => `<tr style="border-bottom:1px solid var(--rl-grey-100)">${cols.map(c => `<td style="padding:6px 10px">${r[c] ?? '-'}</td>`).join('')}</tr>`).join('')}
                </table>
                <p style="font-size:11px;color:var(--rl-grey-500);margin-top:8px">${data.length} records shown (max 50)</p>`;
            } catch(e) {
                body.innerHTML = '<p style="color:var(--rl-red)">Error loading details: ' + e.message + '</p>';
            }
        }

        function drawSankey(container, funnel, backSteps) {
            const W = container.clientWidth || 900;
            const hasBack = backSteps && backSteps.length > 0;
            const topBacks = hasBack ? backSteps.filter(b => (b.transition_count || 0) > 0).sort((a, b) => (b.transition_count || 0) - (a.transition_count || 0)).slice(0, 6) : [];
            const arcBand = topBacks.length ? 60 : 0;
            const baseH = Math.max(400, funnel.length * 52);
            const H = baseH + arcBand;
            const maxVal = funnel[0]?.count || 1;
            const nodeW = 14;
            const pad = 180; // left label space
            const padR = 80; // right for drop-off labels
            const colW = (W - pad - padR) / (funnel.length);
            const maxBarH = baseH * 0.75;

            let svg = `<svg width="${W}" height="${H}" xmlns="http://www.w3.org/2000/svg" style="font-family:Inter,sans-serif">`;

            // Defs for gradients
            svg += `<defs>
                <linearGradient id="flow-grad" x1="0" y1="0" x2="1" y2="0">
                    <stop offset="0%" stop-color="#002A5C" stop-opacity="0.35"/>
                    <stop offset="100%" stop-color="#002A5C" stop-opacity="0.15"/>
                </linearGradient>
                <linearGradient id="drop-grad" x1="0" y1="0" x2="1" y2="0">
                    <stop offset="0%" stop-color="#DC2626" stop-opacity="0.25"/>
                    <stop offset="100%" stop-color="#DC2626" stop-opacity="0.05"/>
                </linearGradient>
            </defs>`;

            const stIdx = {};
            const nodes = [];
            funnel.forEach((f, i) => {
                const barH = (f.count / maxVal) * maxBarH;
                const x = pad + i * colW;
                const y = arcBand + (baseH - barH) / 2;
                nodes.push({ x, y, w: nodeW, h: barH, count: f.count, stage: f.stage });
                stIdx[f.stage] = i;
            });

            // Draw flow paths between nodes
            for (let i = 0; i < nodes.length - 1; i++) {
                const src = nodes[i];
                const dst = nodes[i + 1];
                const flowH = dst.h; // height of continuing flow
                const dropH = src.h - flowH; // height of drop-off

                // Continuing flow (navy)
                const srcY = src.y;
                const dstY = dst.y;
                const cx1 = src.x + src.w + (dst.x - src.x - src.w) * 0.4;
                const cx2 = src.x + src.w + (dst.x - src.x - src.w) * 0.6;

                svg += `<path d="M${src.x + src.w},${srcY} C${cx1},${srcY} ${cx2},${dstY} ${dst.x},${dstY} L${dst.x},${dstY + flowH} C${cx2},${dstY + flowH} ${cx1},${srcY + flowH} ${src.x + src.w},${srcY + flowH} Z" fill="url(#flow-grad)"/>`;

                // Drop-off flow (red, goes down-right)
                if (dropH > 2) {
                    const dropSrcY = srcY + flowH;
                    const dropDstY = H - 20;
                    const dropDstX = (src.x + src.w + dst.x) / 2;
                    const dcx1 = src.x + src.w + 30;
                    const dcx2 = dropDstX - 10;

                    svg += `<path d="M${src.x + src.w},${dropSrcY} C${dcx1},${dropSrcY} ${dcx2},${dropDstY - dropH * 0.3} ${dropDstX},${dropDstY} L${dropDstX + Math.min(dropH * 0.4, 15)},${dropDstY} C${dcx2 + 5},${dropDstY - dropH * 0.3 + 3} ${dcx1 + 3},${dropSrcY + dropH} ${src.x + src.w},${dropSrcY + dropH} Z" fill="url(#drop-grad)"/>`;

                    // Drop-off label
                    const dropCount = src.count - dst.count;
                    const dropPct = ((dropCount / src.count) * 100).toFixed(0);
                    svg += `<text x="${dropDstX + 2}" y="${dropDstY + 14}" fill="#DC2626" font-size="10" opacity="0.7">-${dropCount} (${dropPct}%)</text>`;
                }
            }

            // Back-step ribbon arcs above the bars
            if (topBacks.length) {
                const sorted = topBacks.slice().sort((a, b) => {
                    const sa = Math.abs((stIdx[a.from_stage] || 0) - (stIdx[a.to_stage] || 0));
                    const sb = Math.abs((stIdx[b.from_stage] || 0) - (stIdx[b.to_stage] || 0));
                    return sb - sa;
                });
                const maxCnt = Math.max(...sorted.map(b => b.transition_count || 0));

                sorted.forEach((bs, idx) => {
                    const fi = stIdx[bs.from_stage], ti = stIdx[bs.to_stage];
                    if (fi === undefined || ti === undefined) return;
                    const fn = nodes[fi], tn = nodes[ti];
                    const cnt = bs.transition_count || 0;
                    const rw = Math.max(3, Math.min(10, (cnt / maxCnt) * 10));
                    const op = (0.15 + (cnt / maxCnt) * 0.20).toFixed(2);

                    const sx = fn.x + fn.w / 2, ex = tn.x + tn.w / 2;
                    const sy = fn.y - 3, ey = tn.y - 3;
                    const peakY = Math.max(6, arcBand - 15 - idx * 8);
                    const cpX1 = sx - (sx - ex) * 0.3;
                    const cpX2 = ex + (sx - ex) * 0.3;
                    const hw = rw / 2;

                    svg += `<path d="M${sx - hw},${sy} C${cpX1 - hw},${peakY} ${cpX2 - hw},${peakY} ${ex - hw},${ey} L${ex + hw},${ey} C${cpX2 + hw},${peakY + hw} ${cpX1 + hw},${peakY + hw} ${sx + hw},${sy} Z" fill="#DC2626" fill-opacity="${op}"/>`;
                    svg += `<path d="M${sx},${sy} C${cpX1},${peakY} ${cpX2},${peakY} ${ex},${ey}" fill="none" stroke="#DC2626" stroke-width="1" stroke-opacity="${(parseFloat(op) + 0.1).toFixed(2)}" stroke-dasharray="3,2"/>`;
                    svg += `<polygon points="${ex - 3},${ey - 4} ${ex},${ey + 1} ${ex + 3},${ey - 4}" fill="#DC2626" opacity="${op}"/>`;
                });
            }

            // Draw nodes (bars) - clickable
            nodes.forEach((n, i) => {
                const isLast = i === nodes.length - 1;
                const color = isLast ? '#059669' : '#002A5C';

                // Clickable hit area (wider than visible bar)
                svg += `<rect x="${n.x - 20}" y="${n.y - 25}" width="${n.w + 40}" height="${n.h + 50}" fill="transparent" style="cursor:pointer" onclick="loadStageDetail('${n.stage}')"/>`;
                svg += `<rect x="${n.x}" y="${n.y}" width="${n.w}" height="${n.h}" rx="3" fill="${color}" style="cursor:pointer" onclick="loadStageDetail('${n.stage}')"/>`;

                // Stage label (left of first, above others)
                if (i === 0) {
                    svg += `<text x="${n.x - 8}" y="${n.y + n.h / 2 - 8}" text-anchor="end" fill="#374151" font-size="12" font-weight="600" style="cursor:pointer" onclick="loadStageDetail('${n.stage}')">${n.stage}</text>`;
                    svg += `<text x="${n.x - 8}" y="${n.y + n.h / 2 + 8}" text-anchor="end" fill="#002A5C" font-size="13" font-weight="700">${n.count.toLocaleString()}</text>`;
                } else {
                    svg += `<text x="${n.x + n.w / 2}" y="${n.y - 18}" text-anchor="middle" fill="#374151" font-size="10" font-weight="500" style="cursor:pointer" onclick="loadStageDetail('${n.stage}')">${n.stage}</text>`;
                    svg += `<text x="${n.x + n.w / 2}" y="${n.y - 5}" text-anchor="middle" fill="${color}" font-size="11" font-weight="700">${n.count.toLocaleString()}</text>`;
                }
            });

            // Overall conversion label
            if (nodes.length > 1) {
                const last = nodes[nodes.length - 1];
                const convRate = ((last.count / nodes[0].count) * 100).toFixed(1);
                svg += `<text x="${last.x + last.w + 12}" y="${last.y + last.h / 2 - 6}" fill="#059669" font-size="11" font-weight="700">${convRate}%</text>`;
                svg += `<text x="${last.x + last.w + 12}" y="${last.y + last.h / 2 + 8}" fill="#059669" font-size="10">converted</text>`;
            }

            svg += '</svg>';
            container.innerHTML = svg;
        }

        async function loadISAData() {
            try {
                const [kpis, funnel, backSteps] = await Promise.all([
                    fetchAPI('isa/kpis'),
                    fetchAPI('isa/funnel'),
                    fetchAPI('isa/funnel-transitions').catch(() => [])
                ]);

                document.getElementById('isa-kpis').innerHTML = `
                    <div class="card"><h3>Total Website Sessions</h3><div class="value">${fmt(kpis.total_sessions)}</div><div class="sub">All royallondon.com sessions</div></div>
                    <div class="card"><h3>ISA Journey Sessions</h3><div class="value gold">${fmt(kpis.isa_sessions)}</div><div class="sub">Sessions touching ISA pages</div></div>
                    <div class="card"><h3>ISA Conversion Rate</h3><div class="value">${kpis.conversion_rate}%</div><div class="sub">ISA visit to application</div></div>
                    <div class="card"><h3>Applications Completed</h3><div class="value" style="color:var(--rl-green)">${fmt(kpis.confirmed)}</div><div class="sub">S&S ISA applications confirmed</div></div>
                `;

                drawSankey(document.getElementById('funnel-chart'), funnel, backSteps);

                loadISAMetrics();
            } catch(e) {
                console.error(e);
                document.getElementById('isa-kpis').innerHTML = '<div class="card"><h3>Setup Required</h3><div class="sub">Run the notebooks first to populate data</div></div>';
            }
        }

        async function loadISAMetrics() {
            try {
                const metrics = await fetchAPI('isa/metrics');
                document.getElementById('isa-metrics-table').innerHTML = `<table>
                    <tr><th>Date</th><th>ISA Sessions</th><th>Completed</th><th>Conversion %</th><th>Top Drop-off Stage</th></tr>
                    ${metrics.slice(-14).reverse().map(m => `<tr>
                        <td>${m.metric_date}</td><td>${m.isa_sessions}</td><td>${m.confirmed}</td>
                        <td><strong>${m.conversion_rate}%</strong></td><td>${m.top_drop_off || '-'}</td>
                    </tr>`).join('')}
                </table>`;
            } catch(e) { document.getElementById('isa-metrics-table').innerHTML = '<div class="loading">Error loading metrics</div>'; }
        }

        async function loadChurnData() {
            try {
                const [kpis, customers] = await Promise.all([
                    fetchAPI('churn/kpis'),
                    fetchAPI('churn/top-risk')
                ]);

                document.getElementById('churn-kpis').innerHTML = `
                    <div class="card"><h3>High Risk Members</h3><div class="value" style="color:var(--rl-red)">${kpis.high_risk}</div><div class="sub">Immediate action needed</div></div>
                    <div class="card"><h3>Medium Risk Members</h3><div class="value" style="color:var(--rl-amber)">${kpis.medium_risk}</div><div class="sub">Proactive outreach recommended</div></div>
                    <div class="card"><h3>Healthy Members</h3><div class="value" style="color:var(--rl-green)">${kpis.low_risk}</div><div class="sub">Engaged and active</div></div>
                    <div class="card"><h3>Average Risk Score</h3><div class="value">${kpis.avg_score}</div><div class="sub">ML model prediction (0-1)</div></div>
                `;

                document.getElementById('churn-table').innerHTML = `<table>
                    <tr><th>Member ID</th><th>Risk Score</th><th>Risk Level</th><th>Days Since Visit</th><th>Sessions (30d)</th><th>Action</th></tr>
                    ${customers.map(c => `<tr style="cursor:pointer" onclick="loadMemberDetail('${c.user_id}')">
                        <td><strong style="color:var(--rl-navy);text-decoration:underline">${c.user_id}</strong></td>
                        <td>${c.score}</td>
                        <td><span class="badge ${c.label}">${c.label.toUpperCase()}</span></td>
                        <td>${c.days_inactive}</td>
                        <td>${c.sessions_30d}</td>
                        <td>
                          <button class="btn btn-primary" style="font-size:11px;padding:4px 8px;margin-right:4px" onclick="event.stopPropagation();createTicket('${c.user_id}','call','${c.score}')">Schedule Call</button>
                          <button class="btn btn-gold" style="font-size:11px;padding:4px 8px" onclick="event.stopPropagation();createTicket('${c.user_id}','email','${c.score}')">Send Email</button>
                        </td>
                    </tr>`).join('')}
                </table>`;
            } catch(e) { document.getElementById('churn-kpis').innerHTML = '<div class="card"><h3>Setup Required</h3><div class="sub">Run behavioral analytics notebook first</div></div>'; }
        }

        async function loadAlerts() {
            try {
                const [kpis, alerts] = await Promise.all([
                    fetchAPI('alerts/kpis'),
                    fetchAPI('alerts/list')
                ]);

                const banner = kpis.new_count > 5 ?
                    `<div class="alert-banner"><div class="dot"></div><strong>${kpis.new_count} new retention alerts</strong> require attention from the contact centre team</div>` : '';
                document.getElementById('alert-banner-area').innerHTML = banner;

                document.getElementById('alert-kpis').innerHTML = `
                    <div class="card"><h3>New Alerts Today</h3><div class="value" style="color:var(--rl-red)">${kpis.new_count}</div><div class="sub">Pending contact centre action</div></div>
                    <div class="card"><h3>Total Alerts</h3><div class="value">${kpis.total_count}</div><div class="sub">All tracked member alerts</div></div>
                    <div class="card"><h3>Avg Risk Score</h3><div class="value">${kpis.avg_score}</div><div class="sub">Across alerted members</div></div>
                    <div class="card"><h3>Immediate Calls Needed</h3><div class="value gold">${kpis.immediate_count}</div><div class="sub">High-priority retention calls</div></div>
                `;

                document.getElementById('alerts-table').innerHTML = `<table>
                    <tr><th>Member</th><th>Score</th><th>Risk Signals</th><th>Recommended Action</th><th>Action</th></tr>
                    ${alerts.map(a => `<tr>
                        <td><strong>${a.user_id}</strong></td>
                        <td>${a.score}</td>
                        <td style="font-size:12px">${a.factors}</td>
                        <td style="font-size:12px">${a.action}</td>
                        <td>
                          <button class="btn btn-primary" style="font-size:11px;padding:4px 8px;margin-right:4px" onclick="createTicket('${a.user_id}','call','${a.score}')">Schedule Call</button>
                          <button class="btn btn-gold" style="font-size:11px;padding:4px 8px" onclick="createTicket('${a.user_id}','email','${a.score}')">Send Email</button>
                        </td>
                    </tr>`).join('')}
                </table>`;
            } catch(e) { document.getElementById('alert-kpis').innerHTML = '<div class="card"><h3>Setup Required</h3><div class="sub">Run churn scoring notebook first</div></div>'; }
        }

        async function createTicket(userId, actionType, riskScore) {
            const btn = event.target;
            const origText = btn.textContent;
            btn.disabled = true;
            btn.textContent = 'Creating...';
            try {
                const res = await fetch('/api/tickets/create', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({user_id: userId, action_type: actionType, risk_score: parseFloat(riskScore)})
                });
                const data = await res.json();
                btn.textContent = 'Created';
                btn.style.background = 'var(--rl-green)';
                btn.style.color = 'white';
                showToast(`Ticket ${data.ticket_id} created for ${userId} - ${actionType === 'call' ? 'Call scheduled' : 'Email queued'}`);
            } catch(e) {
                btn.textContent = 'Error';
                btn.style.background = 'var(--rl-red)';
                showToast('Failed to create ticket', true);
            }
            setTimeout(() => { btn.textContent = origText; btn.disabled = false; btn.style.background = ''; btn.style.color = ''; }, 3000);
        }

        function showToast(message, isError) {
            const toast = document.createElement('div');
            toast.style.cssText = `position:fixed;bottom:24px;right:24px;padding:14px 20px;border-radius:8px;color:white;font-size:13px;font-weight:500;z-index:1000;max-width:400px;box-shadow:0 4px 12px rgba(0,0,0,0.15);background:${isError ? 'var(--rl-red)' : 'var(--rl-navy)'};`;
            toast.textContent = message;
            document.body.appendChild(toast);
            setTimeout(() => toast.remove(), 4000);
        }

        function renderInsightCards(container, insights, type) {
            if (insights && insights.length > 0) {
                container.innerHTML = insights.map(i => `
                    <div class="insight-card">
                        <h4>${i.title}</h4>
                        <p>${i.description}</p>
                        ${i.action ? '<span class="tag action">Action: ' + i.action + '</span>' : ''}
                        ${i.reason ? '<span class="tag reason">Cause: ' + i.reason + '</span>' : ''}
                        ${i.priority ? '<span class="tag opportunity">Priority: ' + i.priority + '</span>' : ''}
                    </div>
                `).join('');
            } else {
                container.innerHTML = '<p style="color:var(--rl-grey-500)">No insights available</p>';
            }
        }

        async function loadFunnelInsights() {
            const btn = document.getElementById('funnel-insights-btn');
            const el = document.getElementById('funnel-insights');
            btn.disabled = true;
            btn.textContent = 'Analysing...';
            el.innerHTML = '<div style="padding:12px">Gathering funnel data and generating recommendations...<span class="generating"></span></div>';
            try {
                const res = await fetch('/api/insights/generate');
                const data = await res.json();
                let html = data.summary ? `<div class="insight-card" style="border-left-color:var(--rl-navy)"><p>${data.summary}</p></div>` : '';
                renderInsightCards(el, data.funnel_insights, 'funnel');
                if (html) el.insertAdjacentHTML('afterbegin', html);
            } catch(e) {
                el.innerHTML = '<p style="color:var(--rl-red)">Error: ' + e.message + '</p>';
            }
            btn.disabled = false;
            btn.textContent = 'Analyse Funnel';
        }

        async function loadChurnInsights() {
            const btn = document.getElementById('churn-insights-btn');
            const el = document.getElementById('churn-insights');
            btn.disabled = true;
            btn.textContent = 'Analysing...';
            el.innerHTML = '<div style="padding:12px">Analysing churn patterns and call centre signals...<span class="generating"></span></div>';
            try {
                const res = await fetch('/api/insights/generate');
                const data = await res.json();
                renderInsightCards(el, data.churn_insights, 'churn');
            } catch(e) {
                el.innerHTML = '<p style="color:var(--rl-red)">Error: ' + e.message + '</p>';
            }
            btn.disabled = false;
            btn.textContent = 'Analyse Churn Risk';
        }

        // --- Genie Chat ---
        let genieConversations = {};  // {spaceId: {conversationId, messages}}
        let currentGenieSpace = 'ISA_SPACE_ID';

        function getGenieState() {
            if (!genieConversations[currentGenieSpace]) {
                genieConversations[currentGenieSpace] = {conversationId: null, messages: []};
            }
            return genieConversations[currentGenieSpace];
        }

        function onGenieSpaceChange() {
            currentGenieSpace = document.getElementById('genie-space-select').value;
            restoreGenieMessages();
        }

        const SAMPLE_QUESTIONS = {
            'ISA_SPACE_ID': [
                'What is the overall ISA conversion rate?',
                'Which device type has the highest conversion rate?',
                'Show ISA sessions by traffic source',
                'What is the top funnel drop-off stage?',
                'How many ISA applications were confirmed last week?',
            ],
            'CHURN_SPACE_ID': [
                'How many high risk members are there?',
                'Which members visited withdrawal pages?',
                'Show average sentiment score by call type',
                'What are the top reasons for complaints?',
                'How many members have been inactive for over 14 days?',
            ],
        };

        function renderSampleQuestions() {
            const questions = SAMPLE_QUESTIONS[currentGenieSpace] || [];
            return questions.map(q =>
                `<div style="display:inline-block;margin:3px;padding:6px 12px;background:var(--rl-grey-50);border:1px solid var(--rl-grey-200);border-radius:16px;font-size:11px;cursor:pointer;color:var(--rl-navy)" onclick="document.getElementById('genie-input').value='${q}';sendGenieMessage()">${q}</div>`
            ).join('');
        }

        function resetGenieChat() {
            genieConversations[currentGenieSpace] = {conversationId: null, messages: []};
            const spaceName = currentGenieSpace === 'ISA_SPACE_ID' ? 'ISA Journey' : 'Churn Prevention';
            const msgs = document.getElementById('genie-messages');
            msgs.innerHTML = '<div class="genie-msg assistant"><div class="bubble">Chat cleared. Ask me anything about ' + spaceName + ' data.</div><div style="margin-top:8px">' + renderSampleQuestions() + '</div></div>';
        }

        function restoreGenieMessages() {
            const state = getGenieState();
            const msgs = document.getElementById('genie-messages');
            const spaceName = currentGenieSpace === 'ISA_SPACE_ID' ? 'ISA Journey' : 'Churn Prevention';
            if (state.messages.length === 0) {
                msgs.innerHTML = '<div class="genie-msg assistant"><div class="bubble">Hello! Ask me about ' + spaceName + ' data.</div><div style="margin-top:8px">' + renderSampleQuestions() + '</div></div>';
            } else {
                msgs.innerHTML = state.messages.join('');
            }
            msgs.scrollTop = msgs.scrollHeight;
        }

        function saveGenieMessages() {
            const state = getGenieState();
            const msgs = document.getElementById('genie-messages');
            state.messages = Array.from(msgs.children).map(el => el.outerHTML);
        }

        function toggleGenie() {
            document.getElementById('genie-panel').classList.toggle('open');
            if (document.getElementById('genie-panel').classList.contains('open')) {
                document.getElementById('genie-input').focus();
            }
        }

        function renderMarkdown(text) {
            if (!text) return '';
            var T = String.fromCharCode;
            var LT = T(60);
            var NL = T(10);
            var s = text;
            s = s.replace(/&/g, '&amp;');
            s = s.split(LT).join('&lt;');
            s = s.replace(/>/g, '&gt;');
            s = s.replace(new RegExp('[*][*](.+?)[*][*]','g'), LT+'strong>$1'+LT+'/strong>');
            s = s.replace(new RegExp('[*](.+?)[*]','g'), LT+'em>$1'+LT+'/em>');
            s = s.replace(new RegExp('`([^`]+)`','g'), LT+'code style="background:var(--rl-grey-100);padding:1px 4px;border-radius:3px;font-size:11px">$1'+LT+'/code>');
            s = s.replace(new RegExp('^### (.+)$','gm'), LT+'h4 style="margin:10px 0 4px;color:var(--rl-navy)">$1'+LT+'/h4>');
            s = s.replace(new RegExp('^## (.+)$','gm'), LT+'h3 style="margin:12px 0 4px;color:var(--rl-navy)">$1'+LT+'/h3>');
            s = s.replace(new RegExp('^# (.+)$','gm'), LT+'h3 style="margin:12px 0 6px;color:var(--rl-navy)">$1'+LT+'/h3>');
            s = s.replace(new RegExp('^- (.+)$','gm'), LT+'li style="margin-left:16px;margin-bottom:2px">$1'+LT+'/li>');
            s = s.replace(new RegExp('^[0-9]+[.] (.+)$','gm'), LT+'li style="margin-left:16px;margin-bottom:2px;list-style:decimal">$1'+LT+'/li>');
            s = s.split(NL+NL).join(LT+'br>'+LT+'br>');
            s = s.split(NL).join(LT+'br>');
            return s;
        }

        function addGenieMessage(role, content, sql, resultHtml) {
            const msgs = document.getElementById('genie-messages');
            const div = document.createElement('div');
            div.className = 'genie-msg ' + role;

            const rendered = role === 'assistant' ? renderMarkdown(content) : content.split(String.fromCharCode(60)).join('&lt;').split('>').join('&gt;');
            let html = '<div class="bubble">' + rendered + '</div>';

            if (sql) {
                const sqlId = 'sql-' + Date.now();
                html += '<div class="genie-sql-toggle" onclick="document.getElementById(\\''+sqlId+'\\').classList.toggle(\\'open\\')">Show SQL</div>';
                html += '<div class="genie-sql" id="'+sqlId+'">' + sql + '</div>';
            }

            if (resultHtml) {
                html += resultHtml;
            }

            div.innerHTML = html;
            msgs.appendChild(div);
            msgs.scrollTop = msgs.scrollHeight;
        }

        function addTypingIndicator() {
            const msgs = document.getElementById('genie-messages');
            const div = document.createElement('div');
            div.className = 'genie-msg assistant';
            div.id = 'genie-typing';
            div.innerHTML = '<div class="bubble"><div class="genie-typing"><span class="dot"></span><span class="dot"></span><span class="dot"></span></div><div class="status" id="genie-status">Thinking...</div></div>';
            msgs.appendChild(div);
            msgs.scrollTop = msgs.scrollHeight;
        }

        function updateTypingStatus(text) {
            const el = document.getElementById('genie-status');
            if (el) el.textContent = text;
        }

        function removeTypingIndicator() {
            const el = document.getElementById('genie-typing');
            if (el) el.remove();
        }

        function renderResultTable(columns, data) {
            if (!data || data.length === 0) return '';
            let html = '<table class="genie-result-table"><tr>';
            columns.forEach(c => html += '<th>' + c + '</th>');
            html += '</tr>';
            data.slice(0, 10).forEach(row => {
                html += '<tr>';
                row.forEach(v => html += '<td>' + (v ?? '-') + '</td>');
                html += '</tr>';
            });
            if (data.length > 10) html += '<tr><td colspan="'+columns.length+'" style="color:var(--rl-grey-500);text-align:center">... and '+(data.length-10)+' more rows</td></tr>';
            html += '</table>';
            return html;
        }

        async function sendGenieMessage() {
            const input = document.getElementById('genie-input');
            const btn = document.getElementById('genie-send-btn');
            const question = input.value.trim();
            if (!question) return;

            input.value = '';
            btn.disabled = true;
            addGenieMessage('user', question);
            addTypingIndicator();

            try {
                const state = getGenieState();
                updateTypingStatus('Starting conversation...');

                const res = await fetch('/api/genie/ask', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({
                        space_id: currentGenieSpace,
                        conversation_id: state.conversationId,
                        question: question
                    })
                });
                const data = await res.json();
                removeTypingIndicator();

                if (data.error) {
                    addGenieMessage('assistant', 'Sorry, I encountered an error: ' + data.error);
                } else {
                    state.conversationId = data.conversation_id;
                    const resultTable = data.columns && data.rows ? renderResultTable(data.columns, data.rows) : '';
                    addGenieMessage('assistant', data.answer || 'Here are the results:', data.sql, resultTable);
                }
            } catch(e) {
                removeTypingIndicator();
                addGenieMessage('assistant', 'Connection error: ' + e.message);
            }
            saveGenieMessages();
            btn.disabled = false;
            document.getElementById('genie-input').focus();
        }

        // Load ISA data on page load
        loadISAData();
        restoreGenieMessages();
    </script>
</body>
</html>"""


# --- API Endpoints ---

@app.get("/api/isa/kpis")
async def isa_kpis():
    rows = execute_query(f"""
        SELECT
            SUM(total_sessions) AS total_sessions,
            SUM(isa_sessions) AS isa_sessions,
            ROUND(SUM(isa_applications_confirmed) * 100.0 / NULLIF(SUM(isa_sessions), 0), 2) AS conversion_rate,
            SUM(isa_applications_confirmed) AS confirmed
        FROM {CATALOG}.{SCHEMA}.isa_journey_metrics
    """, prefer_lakebase=True)
    r = rows[0] if rows else {}
    return {
        "total_sessions": r.get("total_sessions", 0),
        "isa_sessions": r.get("isa_sessions", 0),
        "conversion_rate": r.get("conversion_rate", 0),
        "confirmed": r.get("confirmed", 0),
    }


@app.get("/api/isa/funnel")
async def isa_funnel():
    rows = execute_query(f"""
        SELECT
            'ISA Landing' AS stage, COUNT(CASE WHEN reached_isa_landing THEN 1 END) AS count FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'ISA Info', COUNT(CASE WHEN reached_isa_info THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Calculator', COUNT(CASE WHEN reached_isa_calculator THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Apply Start', COUNT(CASE WHEN reached_isa_apply_start THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Personal Details', COUNT(CASE WHEN reached_isa_personal_details THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Investment Choice', COUNT(CASE WHEN reached_isa_investment_choice THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Review', COUNT(CASE WHEN reached_isa_review THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Submit', COUNT(CASE WHEN reached_isa_submit THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Confirmation', COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
    """, prefer_lakebase=True)
    return [{"stage": r["stage"], "count": r["count"] or 0} for r in rows]


@app.get("/api/isa/funnel-transitions")
async def isa_funnel_transitions():
    rows = execute_query(f"""
        SELECT from_stage, to_stage, direction, transition_count, unique_users
        FROM {CATALOG}.{SCHEMA}.ga4_isa_transitions
        WHERE direction = 'backward'
        ORDER BY transition_count DESC
    """)
    return [dict(r) for r in rows]


@app.get("/api/isa/metrics")
async def isa_metrics():
    # Try Lakebase first with Postgres syntax
    if USE_LAKEBASE:
        try:
            rows = execute_query_lakebase("""
                SELECT metric_date::varchar AS metric_date, isa_sessions,
                    isa_applications_confirmed AS confirmed,
                    overall_conversion_rate AS conversion_rate,
                    top_drop_off_stage AS top_drop_off
                FROM isa_journey_metrics ORDER BY metric_date DESC LIMIT 30
            """)
            return rows
        except Exception as e:
            print(f"Lakebase metrics failed ({e}), using warehouse")
    rows = execute_query_warehouse(f"""
        SELECT CAST(metric_date AS STRING) AS metric_date, isa_sessions,
            isa_applications_confirmed AS confirmed,
            overall_conversion_rate AS conversion_rate,
            top_drop_off_stage AS top_drop_off
        FROM {CATALOG}.{SCHEMA}.isa_journey_metrics
        ORDER BY metric_date DESC LIMIT 30
    """)
    return rows


@app.get("/api/churn/kpis")
async def churn_kpis():
    rows = execute_query(f"""
        SELECT
            SUM(CASE WHEN churn_risk_label = 'high' THEN 1 ELSE 0 END) AS high_risk,
            SUM(CASE WHEN churn_risk_label = 'medium' THEN 1 ELSE 0 END) AS medium_risk,
            SUM(CASE WHEN churn_risk_label = 'low' THEN 1 ELSE 0 END) AS low_risk,
            ROUND(AVG(churn_risk_score), 3) AS avg_score
        FROM {CATALOG}.{SCHEMA}.customer_churn_features
    """, prefer_lakebase=True)
    return rows[0] if rows else {}


@app.get("/api/churn/top-risk")
async def churn_top_risk(limit: int = Query(default=25, le=100)):
    rows = execute_query(f"""
        SELECT
            user_id,
            ROUND(churn_risk_score, 3) AS score,
            churn_risk_label AS label,
            days_since_last_visit AS days_inactive,
            sessions_last_30d AS sessions_30d,
            withdrawal_pages_visited_30d AS withdrawal_pages
        FROM {CATALOG}.{SCHEMA}.customer_churn_features
        WHERE churn_risk_label IN ('high', 'medium')
        ORDER BY churn_risk_score DESC
        LIMIT {limit}
    """, prefer_lakebase=True)
    return rows


@app.get("/api/alerts/kpis")
async def alerts_kpis():
    rows = execute_query(f"""
        SELECT
            SUM(CASE WHEN alert_status = 'new' THEN 1 ELSE 0 END) AS new_count,
            COUNT(*) AS total_count,
            ROUND(AVG(churn_risk_score), 3) AS avg_score,
            SUM(CASE WHEN recommended_action LIKE '%Immediate%' THEN 1 ELSE 0 END) AS immediate_count
        FROM {CATALOG}.{SCHEMA}.churn_alerts
    """, prefer_lakebase=True)
    return rows[0] if rows else {}


@app.get("/api/alerts/list")
async def alerts_list(status: Optional[str] = None, limit: int = Query(default=50, le=200)):
    where = f"WHERE alert_status = '{status}'" if status else ""
    # Try Lakebase first (risk_factors is already TEXT there)
    if USE_LAKEBASE:
        try:
            rows = execute_query_lakebase(f"""
                SELECT user_id, ROUND(churn_risk_score::numeric, 3) AS score,
                    risk_factors AS factors, recommended_action AS action,
                    alert_status AS status, alert_timestamp::varchar AS timestamp
                FROM churn_alerts {where}
                ORDER BY churn_risk_score DESC LIMIT {limit}
            """)
            return rows
        except Exception as e:
            print(f"Lakebase alerts failed ({e}), using warehouse")
    rows = execute_query_warehouse(f"""
        SELECT user_id, ROUND(churn_risk_score, 3) AS score,
            ARRAY_JOIN(risk_factors, ', ') AS factors,
            recommended_action AS action, alert_status AS status,
            CAST(alert_timestamp AS STRING) AS timestamp
        FROM {CATALOG}.{SCHEMA}.churn_alerts {where}
        ORDER BY churn_risk_score DESC LIMIT {limit}
    """)
    return rows


@app.get("/api/member/detail")
async def member_detail(user_id: str = Query()):
    """Get full member profile with sessions and call transcripts."""
    # Profile
    profile_rows = execute_query(f"""
        SELECT user_pseudo_id, user_id, CAST(feature_date AS STRING) AS feature_date,
            sessions_last_7d, sessions_last_30d, days_since_last_visit,
            withdrawal_pages_visited_30d, complaint_pages_visited_30d,
            ROUND(churn_risk_score, 3) AS churn_risk_score, churn_risk_label,
            device_category_primary
        FROM {CATALOG}.{SCHEMA}.customer_churn_features
        WHERE user_id = '{user_id}'
        LIMIT 1
    """, prefer_lakebase=True)

    # Sessions
    session_rows = execute_query(f"""
        SELECT session_id, CAST(session_date AS STRING) AS session_date,
            session_duration_seconds, page_views, device_category,
            traffic_source, is_isa_journey
        FROM {CATALOG}.{SCHEMA}.ga4_sessions
        WHERE user_id = '{user_id}'
        ORDER BY session_date DESC
        LIMIT 20
    """)

    # Call transcripts
    call_rows = execute_query(f"""
        SELECT call_type, CAST(call_timestamp AS STRING) AS call_timestamp,
            call_duration_seconds, summary, sentiment_score,
            resolution_status, is_complaint, mentions_leaving
        FROM {CATALOG}.{SCHEMA}.call_center_transcripts
        WHERE user_id = '{user_id}'
        ORDER BY call_timestamp DESC
        LIMIT 15
    """)

    return {
        "profile": profile_rows[0] if profile_rows else None,
        "sessions": session_rows,
        "calls": call_rows,
    }


STAGE_TO_COLUMN = {
    "ISA Landing": "reached_isa_landing",
    "ISA Info": "reached_isa_info",
    "Calculator": "reached_isa_calculator",
    "Apply Start": "reached_isa_apply_start",
    "Personal Details": "reached_isa_personal_details",
    "Investment Choice": "reached_isa_investment_choice",
    "Review": "reached_isa_review",
    "Submit": "reached_isa_submit",
    "Confirmation": "reached_isa_confirmation",
}

@app.get("/api/isa/stage-detail")
async def isa_stage_detail(stage: str = Query(default="ISA Landing")):
    col = STAGE_TO_COLUMN.get(stage)
    if not col:
        return []
    rows = execute_query(f"""
        SELECT user_pseudo_id, session_id,
            CAST(session_date AS STRING) AS session_date,
            device_category, traffic_source, traffic_medium,
            funnel_drop_off_stage
        FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        WHERE {col} = true
        ORDER BY session_date DESC
        LIMIT 50
    """, prefer_lakebase=True)
    return rows


@app.get("/api/insights/generate")
async def generate_insights():
    """Generate AI-powered insights using Databricks Foundation Model API."""
    import json as _json

    # Gather data for analysis
    funnel_data = execute_query(f"""
        SELECT stage, sort_order, visitors, prev_visitors, prev_visitors - visitors AS dropoffs,
        ROUND((prev_visitors - visitors) * 100.0 / NULLIF(prev_visitors, 0), 1) AS dropoff_pct
        FROM (SELECT stage, sort_order, visitors, LAG(visitors) OVER (ORDER BY sort_order) AS prev_visitors
        FROM (SELECT 'ISA Landing' AS stage, 1 AS sort_order, COUNT(CASE WHEN reached_isa_landing THEN 1 END) AS visitors FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'ISA Info', 2, COUNT(CASE WHEN reached_isa_info THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Calculator', 3, COUNT(CASE WHEN reached_isa_calculator THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Apply Start', 4, COUNT(CASE WHEN reached_isa_apply_start THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Personal Details', 5, COUNT(CASE WHEN reached_isa_personal_details THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Investment Choice', 6, COUNT(CASE WHEN reached_isa_investment_choice THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Review', 7, COUNT(CASE WHEN reached_isa_review THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Submit', 8, COUNT(CASE WHEN reached_isa_submit THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        UNION ALL SELECT 'Confirmation', 9, COUNT(CASE WHEN reached_isa_confirmation THEN 1 END) FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel
        )) WHERE prev_visitors IS NOT NULL ORDER BY sort_order
    """)

    churn_data = execute_query(f"""
        SELECT churn_risk_label, COUNT(*) AS customers,
        ROUND(AVG(churn_risk_score), 3) AS avg_score,
        ROUND(AVG(days_since_last_visit), 0) AS avg_days_inactive,
        SUM(CASE WHEN withdrawal_pages_visited_30d > 0 THEN 1 ELSE 0 END) AS visited_withdrawal,
        SUM(CASE WHEN complaint_pages_visited_30d > 0 THEN 1 ELSE 0 END) AS visited_complaints,
        SUM(CASE WHEN has_called_contact_center THEN 1 ELSE 0 END) AS called_centre
        FROM {CATALOG}.{SCHEMA}.customer_churn_features
        GROUP BY churn_risk_label ORDER BY avg_score DESC
    """)

    device_data = execute_query(f"""
        SELECT device_category, COUNT(*) AS sessions,
        ROUND(SUM(CASE WHEN reached_isa_confirmation THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS conversion_rate
        FROM {CATALOG}.{SCHEMA}.ga4_isa_funnel GROUP BY device_category
    """)

    sentiment_data = execute_query(f"""
        SELECT call_type, COUNT(*) AS calls, ROUND(AVG(sentiment_score), 2) AS avg_sentiment,
        SUM(CASE WHEN mentions_leaving THEN 1 ELSE 0 END) AS mentions_leaving
        FROM {CATALOG}.{SCHEMA}.call_center_transcripts
        GROUP BY call_type ORDER BY calls DESC LIMIT 5
    """)

    # Build prompt
    prompt = f"""You are an analytics advisor for Royal London Group, the UK's largest mutual life, pensions and investment company. Analyse the following data and provide actionable insights.

## ISA Application Funnel Drop-offs
{_json.dumps(funnel_data, indent=2)}

## Churn Risk Summary
{_json.dumps(churn_data, indent=2)}

## ISA Conversion by Device
{_json.dumps(device_data, indent=2)}

## Call Centre Top Topics
{_json.dumps(sentiment_data, indent=2)}

Based on this data, provide:

1. **Executive Summary** (2-3 sentences): Key findings across funnel performance and churn risk.

2. **Funnel Insights** (return as JSON array): For each significant drop-off stage, provide:
   - "title": short title
   - "description": what the data shows
   - "reason": probable root cause
   - "action": specific recommended action

3. **Churn Insights** (return as JSON array): For each churn risk pattern, provide:
   - "title": short title
   - "description": what the data shows
   - "action": recommended intervention
   - "priority": "urgent", "high", or "medium"

Format your response as JSON:
{{"summary": "...", "funnel_insights": [...], "churn_insights": [...]}}

Be specific to Royal London's business (ISAs, pensions, mutual status). Reference actual numbers from the data. Keep recommendations actionable for the digital and contact centre teams."""

    try:
        fmapi_payload = {
            "messages": [
                {"role": "system", "content": "You are a senior digital analytics consultant specialising in UK financial services. Always respond with valid JSON."},
                {"role": "user", "content": prompt},
            ],
            "max_tokens": 2000,
            "temperature": 0.3,
        }
        response_data = w.api_client.do(
            "POST",
            "/serving-endpoints/databricks-meta-llama-3-3-70b-instruct/invocations",
            body=fmapi_payload,
        )

        content = response_data["choices"][0]["message"]["content"]

        # Try to parse as JSON
        try:
            # Handle markdown code blocks
            if "```json" in content:
                content = content.split("```json")[1].split("```")[0]
            elif "```" in content:
                content = content.split("```")[1].split("```")[0]
            result = _json.loads(content)
        except _json.JSONDecodeError:
            result = {
                "summary": content,
                "funnel_insights": [],
                "churn_insights": [],
            }

        return result

    except Exception as e:
        return {
            "summary": f"AI analysis unavailable: {str(e)}. Please ensure Foundation Model API is enabled.",
            "funnel_insights": [
                {"title": "Highest Drop-off: Apply Start", "description": f"51.5% of users drop off before starting the application, the largest single loss point.", "reason": "Application form may be too intimidating or require too many details upfront", "action": "Implement progressive disclosure - start with just email and name, collect details incrementally"},
                {"title": "Calculator to Application Gap", "description": "Only 48.5% of calculator users proceed to apply", "reason": "Users may be researching but not ready to commit, or calculator results are discouraging", "action": "Add save-for-later functionality and retargeting email for calculator users who don't proceed"},
                {"title": "Mobile Conversion Lag", "description": "Mobile conversion rate is lower than desktop", "reason": "Complex form fields are harder to complete on mobile screens", "action": "Optimise ISA application for mobile with autofill, larger touch targets, and simplified steps"},
            ],
            "churn_insights": [
                {"title": "Withdrawal Page Visitors", "description": "Members visiting withdrawal pages show high churn intent", "action": "Trigger immediate retention call within 24h for any member viewing withdrawal pages", "priority": "urgent"},
                {"title": "Negative Call Sentiment Cluster", "description": "Members with negative call centre interactions are at elevated risk", "action": "Flag post-call surveys below 3/5 for supervisor follow-up and retention offer", "priority": "high"},
                {"title": "Dormant Member Re-engagement", "description": "Members inactive for 14+ days with prior regular activity show medium risk", "action": "Launch personalised re-engagement email series highlighting ProfitShare and portfolio performance", "priority": "medium"},
            ],
        }


@app.post("/api/tickets/create")
async def create_ticket(request_data: dict):
    """Simulate creating a retention ticket for the contact centre."""
    import uuid
    from datetime import datetime

    user_id = request_data.get("user_id", "unknown")
    action_type = request_data.get("action_type", "call")
    risk_score = request_data.get("risk_score", 0)

    ticket_id = f"RLT-{str(uuid.uuid4())[:8].upper()}"

    # In production, this would integrate with CRM/ticketing system
    # For demo: log the action and return confirmation
    print(f"[TICKET CREATED] {ticket_id} | Member: {user_id} | Action: {action_type} | Risk: {risk_score}")

    return {
        "ticket_id": ticket_id,
        "user_id": user_id,
        "action_type": action_type,
        "risk_score": risk_score,
        "status": "created",
        "assigned_team": "Edinburgh Retention" if risk_score >= 0.5 else "Wilmslow Outreach",
        "priority": "urgent" if risk_score >= 0.5 else "normal",
        "created_at": datetime.utcnow().isoformat(),
        "message": f"{'Retention call' if action_type == 'call' else 'Personalised email'} scheduled for member {user_id}",
    }


@app.post("/api/genie/ask")
async def genie_ask(request_data: dict):
    """Send a question to a Genie space and poll for results."""
    import time as _time

    space_id = request_data.get("space_id", "")
    conversation_id = request_data.get("conversation_id")
    question = request_data.get("question", "")

    # Map placeholder IDs to the dynamically created Genie space
    _genie_id = os.getenv("GENIE_SPACE_ID", "")
    SPACE_MAP = {
        "ISA_SPACE_ID": _genie_id,
        "CHURN_SPACE_ID": _genie_id,
    }
    space_id = SPACE_MAP.get(space_id, space_id)

    try:
        # Start or continue conversation
        if conversation_id:
            # Continue existing conversation
            msg_resp = w.api_client.do(
                "POST",
                f"/api/2.0/genie/spaces/{space_id}/conversations/{conversation_id}/messages",
                body={"content": question},
            )
        else:
            # Start new conversation
            conv_resp = w.api_client.do(
                "POST",
                f"/api/2.0/genie/spaces/{space_id}/start-conversation",
                body={"content": question},
            )
            conversation_id = conv_resp.get("conversation_id")
            msg_resp = conv_resp

        message_id = msg_resp.get("message_id")

        # Poll for completion (max 45 seconds)
        answer = None
        sql_query = None
        columns = None
        rows = None

        for attempt in range(30):
            _time.sleep(1.5)

            poll_resp = w.api_client.do(
                "GET",
                f"/api/2.0/genie/spaces/{space_id}/conversations/{conversation_id}/messages/{message_id}",
            )

            status = poll_resp.get("status", "")
            if status in ("COMPLETED", "COMPLETED_WITH_ERROR"):
                # Extract results
                attachments = poll_resp.get("attachments", [])
                for att in attachments:
                    if att.get("text"):
                        answer = att["text"].get("content", "")
                    if att.get("query"):
                        sql_query = att["query"].get("query", "")
                        # Get query result
                        query_result = att["query"].get("result")
                        if query_result:
                            columns = [c.get("name", "") for c in query_result.get("columns", [])]
                            rows = query_result.get("data_array", [])

                if not answer:
                    answer = poll_resp.get("content", "I found the results for you.")
                break

            if status == "FAILED":
                return {"error": poll_resp.get("error", "Query failed"), "conversation_id": conversation_id}

        if answer is None:
            answer = "The query is still processing. Please try again in a moment."

        return {
            "answer": answer,
            "sql": sql_query,
            "columns": columns,
            "rows": rows[:50] if rows else None,
            "conversation_id": conversation_id,
        }

    except Exception as e:
        return {"error": str(e), "conversation_id": conversation_id}


@app.get("/api/health")
async def health():
    return {"status": "healthy", "catalog": CATALOG, "schema": SCHEMA, "warehouse_id": WAREHOUSE_ID}


@app.get("/api/debug")
async def debug():
    """Debug endpoint to test SQL connectivity and data access."""
    import traceback
    results = {}
    # Test 1: basic connectivity
    try:
        response = w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement="SELECT 1 AS test",
            wait_timeout="30s",
        )
        results["connectivity"] = str(response.status.state)
    except Exception as e:
        results["connectivity_error"] = str(e)

    # Test 2: can we access the table?
    try:
        response = w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement=f"SELECT COUNT(*) AS cnt FROM {CATALOG}.{SCHEMA}.isa_journey_metrics",
            wait_timeout="30s",
        )
        results["table_status"] = str(response.status.state)
        if response.status.error:
            results["table_error"] = str(response.status.error)
        if response.result and response.result.data_array:
            results["table_row_count"] = response.result.data_array[0][0]
        else:
            results["table_data"] = "no result"
    except Exception as e:
        results["table_error"] = str(e)

    # Test 3: actual KPI query
    try:
        response = w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement=f"SELECT SUM(total_sessions) AS total_sessions, SUM(isa_sessions) AS isa_sessions FROM {CATALOG}.{SCHEMA}.isa_journey_metrics",
            wait_timeout="30s",
        )
        results["kpi_status"] = str(response.status.state)
        if response.status.error:
            results["kpi_error"] = str(response.status.error)
        if response.result and response.result.data_array:
            results["kpi_raw"] = response.result.data_array[0]
            results["kpi_columns"] = [c.name for c in response.manifest.schema.columns]
        else:
            results["kpi_data"] = "no result"
    except Exception as e:
        results["kpi_error"] = str(e)
        results["kpi_traceback"] = traceback.format_exc()

    # Test 4: test execute_query function itself
    try:
        eq_result = execute_query(f"SELECT SUM(total_sessions) AS total_sessions FROM {CATALOG}.{SCHEMA}.isa_journey_metrics")
        results["execute_query_result"] = eq_result
        results["execute_query_len"] = len(eq_result)
    except Exception as e:
        results["execute_query_error"] = str(e)
        import traceback
        results["execute_query_traceback"] = traceback.format_exc()

    results["host"] = w.config.host
    results["warehouse_id"] = WAREHOUSE_ID
    results["catalog"] = CATALOG
    results["auth_type"] = w.config.auth_type
    return results
