"""
Brick-Con Challenge UC1 - Field Operations Center
Agentic Wind Turbine Maintenance - Databricks App (Flask)
"""
import os, json, time
import psycopg2
from flask import Flask, jsonify, request
from databricks import sql
from databricks.sdk.core import Config
from databricks.sdk import WorkspaceClient

try:
    from img_pipeline import IMG_PIPELINE
    from img_catalog import IMG_CATALOG
    from img_work_orders_table import IMG_WORK_ORDERS_TABLE
    from img_mlflow import IMG_MLFLOW
except ImportError:
    IMG_PIPELINE = IMG_CATALOG = IMG_WORK_ORDERS_TABLE = IMG_MLFLOW = ""

app = Flask(__name__)

HOST  = "fevm-brickcon-field-ops.cloud.databricks.com"
WH_ID = "f9690d61bca42e29"

cfg = Config()

# ── Lakebase (PostgreSQL) config ─────────────────────────────────────────────
LB_HOST     = "ep-long-cloud-d2cva8ee.database.us-east-1.cloud.databricks.com"
LB_DATABASE = "field_ops"
LB_ENDPOINT = "projects/field-ops-live/branches/production/endpoints/primary"

_lb_token        = None
_lb_token_expiry = 0.0
_lb_user         = None


def _read_secret(key):
    """Read a secret from Databricks Secrets via REST API using the app SP's token."""
    import urllib.request, base64 as b64
    auth_headers = dict(cfg.authenticate())
    req = urllib.request.Request(
        f"https://{HOST}/api/2.0/secrets/get?scope=brickcon-lakebase&key={key}",
        headers=auth_headers,
    )
    with urllib.request.urlopen(req) as resp:
        return b64.b64decode(json.loads(resp.read())["value"]).decode()


def get_lb_conn():
    """Return a psycopg2 connection to Lakebase, refreshing the OAuth token as needed.
    Reads a PAT from Databricks Secrets (SP has READ access) and uses it to generate
    Lakebase credentials as a known workspace user, since SP JWT auth is not supported.
    """
    global _lb_token, _lb_token_expiry, _lb_user
    now = time.time()
    if _lb_token is None or now >= _lb_token_expiry:
        import urllib.request
        pat  = _read_secret("lakebase_pat")
        user = _read_secret("lakebase_user")
        req  = urllib.request.Request(
            f"https://{HOST}/api/2.0/postgres/credentials",
            data=json.dumps({"endpoint": LB_ENDPOINT}).encode(),
            headers={"Authorization": f"Bearer {pat}", "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req) as resp:
            creds = json.loads(resp.read())
        _lb_token        = creds["token"]
        _lb_token_expiry = now + 3300  # refresh 5 min before 1-hour expiry
        _lb_user         = user
    return psycopg2.connect(
        host=LB_HOST, port=5432, database=LB_DATABASE,
        user=_lb_user, password=_lb_token, sslmode="require",
    )


def run_query(sql_text):
    with sql.connect(
        server_hostname=HOST,
        http_path=f"/sql/1.0/warehouses/{WH_ID}",
        credentials_provider=lambda: cfg.authenticate,
    ) as conn:
        with conn.cursor() as c:
            c.execute(sql_text)
            cols = [d[0] for d in c.description]
            return [dict(zip(cols, row)) for row in c.fetchall()]


@app.route("/api/work-orders")
def api_work_orders():
    try:
        rows = run_query("""
            SELECT work_order_id, asset_id, site, model, serial_number,
                   failure_type, severity, max_vibration_hz, max_temperature_c,
                   parts_list, ai_repair_summary, safety_checklist,
                   assigned_technician, status, created_at, predicted_failure_date
            FROM brickcon_field_ops_catalog.field_operations.field_work_orders
            ORDER BY created_at DESC LIMIT 50
        """)
        for r in rows:
            for k, v in r.items():
                if hasattr(v, "isoformat"):
                    r[k] = v.isoformat()
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/asset-health")
def api_asset_health():
    try:
        rows = run_query("""
            SELECT asset_id, model, site, status,
                   avg_vibration_hz, max_vibration_hz,
                   avg_temperature_c, anomaly_readings,
                   total_readings, anomaly_rate_pct, health_score
            FROM brickcon_field_ops_catalog.field_operations.gold_asset_health
            ORDER BY anomaly_rate_pct DESC LIMIT 20
        """)
        for r in rows:
            for k, v in r.items():
                if hasattr(v, "isoformat"):
                    r[k] = v.isoformat()
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/update-work-order", methods=["POST"])
def api_update_work_order():
    try:
        body = request.get_json()
        wo_id      = str(body["work_order_id"]).replace("'", "")
        new_status = str(body["status"]).replace("'", "")
        tech       = str(body.get("technician", "")).replace("'", "")
        run_query(f"""
            UPDATE brickcon_field_ops_catalog.field_operations.field_work_orders
            SET status = '{new_status}',
                assigned_technician = '{tech}',
                updated_at = current_timestamp()
            WHERE work_order_id = '{wo_id}'
        """)
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/debug-lb")
def api_debug_lb():
    """Diagnostic: verify Lakebase connectivity."""
    try:
        conn = get_lb_conn()
        cur  = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM live_asset_status")
        count = cur.fetchone()[0]
        cur.close()
        conn.close()
        return jsonify({"ok": True, "lb_user": _lb_user, "row_count": count})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/live-status")
def api_live_status():
    try:
        conn = get_lb_conn()
        cur  = conn.cursor()
        cur.execute("""
            SELECT asset_id, asset_name, site, latitude, longitude,
                   operational_state, current_power_kw, wind_speed_ms,
                   rotor_rpm, temperature_c,
                   to_char(last_heartbeat AT TIME ZONE 'UTC',
                           'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS last_heartbeat,
                   technician_onsite, alert_count, notes,
                   to_char(updated_at AT TIME ZONE 'UTC',
                           'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS updated_at
            FROM live_asset_status
            ORDER BY site, asset_id
        """)
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        cur.close()
        conn.close()
        return jsonify(rows)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/live-status/update", methods=["POST"])
def api_live_status_update():
    try:
        body  = request.get_json()
        asset_id = str(body["asset_id"])[:50]
        state    = str(body["state"])[:30]
        tech     = str(body.get("technician") or "")[:100]
        notes    = str(body.get("notes") or "")[:500]
        conn = get_lb_conn()
        cur  = conn.cursor()
        cur.execute(
            """UPDATE live_asset_status
               SET operational_state  = %s,
                   technician_onsite  = NULLIF(%s, ''),
                   notes              = NULLIF(%s, ''),
                   updated_at         = NOW()
               WHERE asset_id = %s""",
            (state, tech, notes, asset_id),
        )
        conn.commit()
        cur.close()
        conn.close()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Field Operations Center</title>
<style>
:root {
  --bg: #0a0f1e; --sb: #0d1426; --card: #111827; --card2: #1a2236;
  --bdr: #1f2d47; --txt: #e2e8f0; --muted: #64748b;
  --blue: #2563eb; --blue2: #60a5fa; --green: #22c55e;
  --red: #ef4444; --yellow: #f59e0b; --r: 10px;
}
* { box-sizing: border-box; margin: 0; padding: 0; }
body { font-family: -apple-system, BlinkMacSystemFont, "Inter", sans-serif; background: var(--bg); color: var(--txt); min-height: 100vh; display: flex; }
.sidebar { width: 220px; min-height: 100vh; background: var(--sb); border-right: 1px solid var(--bdr); display: flex; flex-direction: column; position: fixed; top: 0; left: 0; bottom: 0; z-index: 100; }
.sb-logo { padding: 1.4rem 1.25rem; border-bottom: 1px solid var(--bdr); }
.sb-logo .ic { font-size: 1.5rem; }
.sb-logo .t { font-size: .85rem; font-weight: 700; color: #fff; margin-top: .3rem; }
.sb-logo .s { font-size: .62rem; color: var(--muted); margin-top: 2px; text-transform: uppercase; letter-spacing: .04em; }
.sb-nav { flex: 1; padding: .75rem 0; }
.nav-lbl { font-size: .58rem; text-transform: uppercase; letter-spacing: .1em; color: var(--muted); padding: 0 1.25rem; margin: .7rem 0 .2rem; }
.nav-item { display: flex; align-items: center; gap: .5rem; padding: .5rem 1.25rem; font-size: .79rem; color: var(--muted); cursor: pointer; border-left: 3px solid transparent; transition: all .15s; }
.nav-item:hover { background: rgba(37,99,235,.1); color: var(--txt); }
.nav-item.active { background: rgba(37,99,235,.15); color: var(--blue2); border-left-color: var(--blue2); }
.sb-foot { padding: 1rem 1.25rem; border-top: 1px solid var(--bdr); }
.live { display: flex; align-items: center; gap: .35rem; font-size: .68rem; color: var(--green); }
.dot { width: 6px; height: 6px; background: var(--green); border-radius: 50%; animation: pulse 1.5s infinite; }
@keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.4} }
.db-logo { margin-top: .4rem; font-size: .62rem; color: var(--muted); }
.main { margin-left: 220px; flex: 1; display: flex; flex-direction: column; }
.topbar { height: 52px; background: var(--sb); border-bottom: 1px solid var(--bdr); display: flex; align-items: center; justify-content: space-between; padding: 0 1.75rem; position: sticky; top: 0; z-index: 99; }
.topbar-t { font-size: .92rem; font-weight: 700; color: #fff; }
.topbar-r { display: flex; align-items: center; gap: 1rem; }
.badge-ch { background: rgba(37,99,235,.2); border: 1px solid rgba(37,99,235,.4); color: var(--blue2); font-size: .62rem; padding: 2px 9px; border-radius: 20px; font-weight: 700; letter-spacing: .04em; }
.t-time { font-size: .72rem; color: var(--muted); }
.content { padding: 1.25rem 1.75rem; flex: 1; }
.kpi-row { display: grid; grid-template-columns: repeat(4,1fr); gap: .9rem; margin-bottom: 1.25rem; }
.kpi-card { background: var(--card); border: 1px solid var(--bdr); border-radius: var(--r); padding: 1.1rem 1.25rem; display: flex; align-items: center; gap: .85rem; }
.kpi-ic { font-size: 1.4rem; }
.kpi-v { font-size: 1.6rem; font-weight: 800; }
.kpi-l { font-size: .65rem; text-transform: uppercase; letter-spacing: .05em; color: var(--muted); margin-top: 3px; }
.tab-content { display: none; }
.tab-content.active { display: block; }
.sec-hdr { display: flex; align-items: center; justify-content: space-between; margin-bottom: 1rem; }
.sec-t { font-size: .92rem; font-weight: 700; color: #fff; }
.ref-btn { background: rgba(37,99,235,.1); border: 1px solid rgba(37,99,235,.3); color: var(--blue2); font-size: .72rem; padding: 3px 10px; border-radius: 6px; cursor: pointer; }
.wo-list { display: flex; flex-direction: column; gap: .75rem; }
.wo-card { background: var(--card); border: 1px solid var(--bdr); border-radius: var(--r); border-left: 4px solid var(--yellow); overflow: hidden; }
.wo-card.critical { border-left-color: var(--red); }
.wo-card.resolved { border-left-color: var(--green); opacity: .72; }
.wo-hdr { display: flex; align-items: center; justify-content: space-between; padding: .85rem 1.1rem; cursor: pointer; }
.wo-tt { font-size: .85rem; font-weight: 600; color: #fff; }
.wo-mt { font-size: .7rem; color: var(--muted); margin-top: 2px; }
.wo-bgs { display: flex; align-items: center; gap: .4rem; }
.bdg { font-size: .6rem; font-weight: 700; padding: 2px 7px; border-radius: 20px; text-transform: uppercase; letter-spacing: .04em; }
.bdg-cr { background: rgba(239,68,68,.15); border: 1px solid rgba(239,68,68,.4); color: var(--red); }
.bdg-wa { background: rgba(245,158,11,.15); border: 1px solid rgba(245,158,11,.4); color: var(--yellow); }
.bdg-re { background: rgba(34,197,94,.15); border: 1px solid rgba(34,197,94,.4); color: var(--green); }
.bdg-ip { background: rgba(37,99,235,.15); border: 1px solid rgba(37,99,235,.4); color: var(--blue2); }
.bdg-op { background: rgba(37,99,235,.15); border: 1px solid rgba(37,99,235,.4); color: var(--blue2); }
.wo-body { padding: 0 1.1rem 1.1rem; border-top: 1px solid var(--bdr); display: none; }
.wo-body.open { display: block; }
.wo-grid { display: grid; grid-template-columns: 1fr 1fr; gap: .65rem; margin: .85rem 0; }
.mbox { background: var(--card2); border-radius: 8px; padding: .65rem .9rem; }
.mv { font-size: 1.2rem; font-weight: 700; }
.ml { font-size: .62rem; text-transform: uppercase; color: var(--muted); margin-top: 2px; }
.md { font-size: .67rem; color: var(--red); margin-top: 2px; }
.parts { display: flex; flex-wrap: wrap; gap: .35rem; margin-bottom: .65rem; }
.pill { background: rgba(37,99,235,.1); border: 1px solid rgba(37,99,235,.3); color: var(--blue2); font-size: .67rem; padding: 2px 9px; border-radius: 20px; }
.ai-box { background: var(--card2); border-radius: 8px; padding: .65rem .9rem; margin-bottom: .65rem; border-left: 3px solid var(--blue); }
.ai-lbl { font-size: .6rem; text-transform: uppercase; letter-spacing: .1em; color: var(--blue2); font-weight: 700; margin-bottom: .4rem; }
.ai-txt { font-size: .79rem; line-height: 1.5; color: var(--txt); }
.ck-list { display: flex; flex-direction: column; gap: .3rem; margin-bottom: .65rem; }
.ck-item { display: flex; align-items: center; gap: .5rem; font-size: .79rem; cursor: pointer; }
.ck-item input { accent-color: var(--blue); width: 13px; height: 13px; }
.su { display: flex; align-items: flex-end; gap: .75rem; margin-top: .65rem; padding-top: .65rem; border-top: 1px solid var(--bdr); }
.fg { display: flex; flex-direction: column; gap: 3px; }
.fl { font-size: .6rem; text-transform: uppercase; letter-spacing: .05em; color: var(--muted); }
select, input[type=text] { background: var(--card2); border: 1px solid var(--bdr); color: var(--txt); border-radius: 6px; padding: 5px 9px; font-size: .79rem; outline: none; }
.btn-upd { background: var(--blue); color: #fff; border: none; border-radius: 6px; padding: 6px 14px; font-size: .79rem; font-weight: 600; cursor: pointer; }
.asset-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px,1fr)); gap: .9rem; }
.ac { background: var(--card); border: 1px solid var(--bdr); border-radius: var(--r); padding: 1.1rem; }
.ac-t { font-size: .85rem; font-weight: 600; color: #fff; }
.ac-md { font-size: .68rem; color: var(--muted); margin-top: 2px; }
.pb-l { display: flex; justify-content: space-between; font-size: .67rem; color: var(--muted); margin-bottom: 3px; margin-top: .65rem; }
.pb { height: 5px; background: var(--bdr); border-radius: 3px; overflow: hidden; }
.pb-bar { height: 100%; border-radius: 3px; }
.arch-flow { display: flex; align-items: center; overflow-x: auto; padding: 1.25rem; background: var(--card); border: 1px solid var(--bdr); border-radius: var(--r); margin-bottom: 1.25rem; gap: 0; }
.an { background: var(--card2); border: 1px solid var(--bdr); border-radius: 9px; padding: .65rem .9rem; text-align: center; min-width: 105px; flex-shrink: 0; }
.an .ni { font-size: 1.1rem; }
.an .nt { font-size: .72rem; font-weight: 600; margin-top: .2rem; color: #fff; }
.an .ns { font-size: .58rem; color: var(--muted); margin-top: 2px; }
.arr { color: var(--muted); font-size: 1.1rem; padding: 0 .25rem; flex-shrink: 0; }
.arch-imgs { display: grid; grid-template-columns: 1fr 1fr; gap: .9rem; }
.aic { background: var(--card); border: 1px solid var(--bdr); border-radius: var(--r); overflow: hidden; }
.ail { padding: .65rem .9rem; font-size: .72rem; font-weight: 600; color: #fff; border-bottom: 1px solid var(--bdr); display: flex; align-items: center; gap: .35rem; }
.ail .d { width: 8px; height: 8px; border-radius: 50%; flex-shrink: 0; }
.aic img { width: 100%; display: block; }
.loading { text-align: center; padding: 3rem; color: var(--muted); font-size: .82rem; }
.sp { display: inline-block; width: 18px; height: 18px; border: 2px solid var(--bdr); border-top-color: var(--blue); border-radius: 50%; animation: spin .8s linear infinite; margin-right: .4rem; vertical-align: middle; }
@keyframes spin { to { transform: rotate(360deg); } }
.toast { position: fixed; bottom: 1.25rem; right: 1.25rem; z-index: 999; background: var(--card2); border: 1px solid var(--green); border-radius: 8px; padding: .65rem 1.1rem; font-size: .79rem; color: var(--green); transform: translateY(100px); opacity: 0; transition: all .3s; pointer-events: none; }
.toast.show { transform: translateY(0); opacity: 1; }
code { background: var(--card2); padding: 1px 5px; border-radius: 4px; font-size: .82em; }
.ls-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(220px,1fr)); gap: .75rem; }
.ls-card { background: var(--card); border: 1px solid var(--bdr); border-radius: var(--r); padding: .9rem 1rem; border-left: 4px solid var(--green); }
.ls-card.alert { border-left-color: var(--red); }
.ls-card.maintenance { border-left-color: var(--blue2); }
.ls-card.offline { border-left-color: var(--muted); opacity: .6; }
.ls-t { font-size: .82rem; font-weight: 600; color: #fff; }
.ls-s { font-size: .67rem; color: var(--muted); margin-top: 2px; }
.ls-vals { display: grid; grid-template-columns: 1fr 1fr; gap: .35rem; margin: .65rem 0; }
.ls-v { background: var(--card2); border-radius: 6px; padding: .35rem .5rem; text-align: center; }
.ls-vv { font-size: .9rem; font-weight: 700; }
.ls-vl { font-size: .55rem; text-transform: uppercase; color: var(--muted); margin-top: 1px; }
.ls-hb { font-size: .62rem; color: var(--muted); margin-bottom: .5rem; }
.btn-sm { background: rgba(37,99,235,.1); border: 1px solid rgba(37,99,235,.3); color: var(--blue2); font-size: .67rem; padding: 3px 8px; border-radius: 4px; cursor: pointer; }
.ls-edit { display: none; margin-top: .5rem; padding-top: .5rem; border-top: 1px solid var(--bdr); }
.ls-edit.open { display: block; }

/* ── Intro / Context Tab ────────────────────────────────────────────────── */
#tab-intro { padding: 0; margin: -1.25rem -1.75rem; overflow: hidden; height: calc(100vh - 52px); flex-direction: column; }
#tab-intro.active { display: flex; }
.intro-scroll { flex: 1; overflow-y: auto; overflow-x: hidden; scroll-behavior: smooth; }
.intro-hero { position: relative; height: calc(100vh - 52px); overflow: hidden; display: flex; align-items: center; background: #050b18; }
#intro-canvas { position: absolute; inset: 0; width: 100%; height: 100%; }
.hero-overlay { position: absolute; inset: 0; background: radial-gradient(ellipse 60% 80% at 20% 50%, rgba(37,99,235,.06) 0%, transparent 70%), radial-gradient(ellipse 40% 60% at 75% 30%, rgba(96,165,250,.04) 0%, transparent 60%); pointer-events: none; }
/* Energy rings – right side decorative */
.energy-rings { position: absolute; right: 8%; top: 50%; transform: translateY(-50%); width: 380px; height: 380px; pointer-events: none; }
.ring { position: absolute; border-radius: 50%; border: 1px solid rgba(37,99,235,.22); }
.ring:nth-child(1) { inset: 0; animation: spinRing 22s linear infinite; }
.ring:nth-child(2) { inset: 11%; border-color: rgba(96,165,250,.16); animation: spinRing 35s linear infinite reverse; }
.ring:nth-child(3) { inset: 24%; border-color: rgba(37,99,235,.12); animation: spinRing 50s linear infinite; }
.ring::before { content: ''; position: absolute; width: 7px; height: 7px; background: var(--blue2); border-radius: 50%; top: -3.5px; left: 50%; transform: translateX(-50%); box-shadow: 0 0 10px 3px rgba(96,165,250,.6); }
.ring:nth-child(2)::before { width: 5px; height: 5px; top: -2.5px; box-shadow: 0 0 8px 2px rgba(96,165,250,.5); }
.ring:nth-child(3)::before { width: 4px; height: 4px; top: -2px; background: var(--blue); box-shadow: 0 0 6px 2px rgba(37,99,235,.5); }
.turbine-svg { position: absolute; top: 50%; left: 50%; transform: translate(-50%, -50%); animation: spinBlades 10s linear infinite; opacity: .5; }
@keyframes spinRing { to { transform: rotate(360deg); } }
@keyframes spinBlades { to { transform: translate(-50%, -50%) rotate(360deg); } }
/* Hero text */
.hero-content { position: relative; z-index: 10; padding: 0 4rem; max-width: 580px; animation: heroIn 1.4s cubic-bezier(.34,1.1,.64,1) both; }
@keyframes heroIn { from { opacity: 0; transform: translateX(-50px); } to { opacity: 1; transform: translateX(0); } }
.hero-overline { font-size: .6rem; text-transform: uppercase; letter-spacing: .18em; color: var(--blue2); font-weight: 700; margin-bottom: 1rem; display: flex; align-items: center; gap: .6rem; }
.hero-overline::before { content: ''; display: inline-block; width: 28px; height: 2px; background: linear-gradient(90deg, var(--blue), var(--blue2)); border-radius: 2px; }
.hero-title { font-size: 3rem; font-weight: 800; line-height: 1.08; color: #fff; margin-bottom: 1.1rem; letter-spacing: -.025em; }
.hero-hl { background: linear-gradient(135deg, #60a5fa 0%, #3b82f6 50%, #93c5fd 100%); -webkit-background-clip: text; -webkit-text-fill-color: transparent; background-clip: text; }
.hero-desc { font-size: .9rem; line-height: 1.75; color: rgba(226,232,240,.65); margin-bottom: 2rem; max-width: 460px; }
.hero-stats { display: flex; gap: 2rem; margin-bottom: 2.5rem; }
.hero-stat-v { font-size: 1.75rem; font-weight: 800; color: var(--blue2); line-height: 1; }
.hero-stat-l { font-size: .58rem; text-transform: uppercase; letter-spacing: .08em; color: var(--muted); margin-top: 4px; }
.hero-btn { display: inline-flex; align-items: center; gap: .5rem; background: var(--blue); color: #fff; border: none; border-radius: 8px; padding: .8rem 1.75rem; font-size: .85rem; font-weight: 600; cursor: pointer; transition: all .2s; letter-spacing: .02em; }
.hero-btn:hover { background: #1d4ed8; transform: translateY(-2px); box-shadow: 0 10px 30px rgba(37,99,235,.45); }
.hero-btn .arr { transition: transform .2s; }
.hero-btn:hover .arr { transform: translateX(4px); }
.scroll-hint { position: absolute; bottom: 2rem; left: 50%; transform: translateX(-50%); font-size: .6rem; text-transform: uppercase; letter-spacing: .15em; color: var(--muted); display: flex; flex-direction: column; align-items: center; gap: .5rem; animation: scrollBounce 2.2s ease-in-out infinite; }
.scroll-line { width: 1px; height: 36px; background: linear-gradient(to bottom, rgba(96,165,250,.6), transparent); }
@keyframes scrollBounce { 0%,100%{transform:translateX(-50%) translateY(0)} 50%{transform:translateX(-50%) translateY(7px)} }
/* Context body */
.intro-body { background: var(--bg); }
.ctx-wrap { max-width: 1080px; margin: 0 auto; padding: 5rem 3.5rem; }
.ctx-section { display: grid; grid-template-columns: 1fr 1fr; gap: 4.5rem; align-items: center; opacity: 0; transform: translateY(44px); transition: opacity .9s ease, transform .9s ease; }
.ctx-section + .ctx-section { margin-top: 5rem; padding-top: 4rem; border-top: 1px solid rgba(31,45,71,.6); }
.ctx-section.vis { opacity: 1; transform: translateY(0); }
.ctx-section.rev .ctx-text { order: 2; }
.ctx-section.rev .ctx-vis { order: 1; }
.ctx-tag { display: inline-block; font-size: .58rem; text-transform: uppercase; letter-spacing: .12em; font-weight: 700; color: var(--blue2); background: rgba(37,99,235,.08); border: 1px solid rgba(37,99,235,.22); border-radius: 20px; padding: 3px 11px; margin-bottom: .9rem; }
.ctx-h { font-size: 1.8rem; font-weight: 800; color: #fff; line-height: 1.18; margin-bottom: .85rem; letter-spacing: -.02em; }
.ctx-p { font-size: .83rem; line-height: 1.8; color: rgba(226,232,240,.6); margin-bottom: 1.1rem; }
.ctx-ul { list-style: none; display: flex; flex-direction: column; gap: .5rem; }
.ctx-ul li { display: flex; align-items: flex-start; gap: .65rem; font-size: .8rem; color: rgba(226,232,240,.75); opacity: 0; transform: translateX(-14px); transition: opacity .5s ease, transform .5s ease; }
.ctx-section.vis .ctx-ul li:nth-child(1) { opacity:1;transform:none;transition-delay:.15s; }
.ctx-section.vis .ctx-ul li:nth-child(2) { opacity:1;transform:none;transition-delay:.28s; }
.ctx-section.vis .ctx-ul li:nth-child(3) { opacity:1;transform:none;transition-delay:.41s; }
.ctx-section.vis .ctx-ul li:nth-child(4) { opacity:1;transform:none;transition-delay:.54s; }
.ctx-ul li::before { content: ''; flex-shrink: 0; width: 5px; height: 5px; background: var(--blue); border-radius: 50%; margin-top: .48rem; box-shadow: 0 0 5px rgba(37,99,235,.7); }
/* Image visual */
.ctx-img-card { border-radius: 14px; overflow: hidden; border: 1px solid var(--bdr); background: var(--card); box-shadow: 0 24px 64px rgba(0,0,0,.45); transition: transform .4s ease, box-shadow .4s ease; }
.ctx-img-card:hover { transform: translateY(-5px); box-shadow: 0 32px 72px rgba(0,0,0,.55); }
.ctx-img-lbl { padding: .55rem .9rem; font-size: .62rem; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: .07em; border-bottom: 1px solid var(--bdr); display: flex; align-items: center; gap: .4rem; }
.ctx-img-lbl .dot { width: 6px; height: 6px; border-radius: 50%; flex-shrink: 0; }
.ctx-img-card img { width: 100%; display: block; }
/* Stats grid visual for section 1 */
.ctx-stat-grid { display: grid; grid-template-columns: 1fr 1fr; gap: .8rem; }
.ctx-stat-box { background: var(--card); border: 1px solid var(--bdr); border-radius: 12px; padding: 1.1rem 1.2rem; }
.ctx-stat-box .sv { font-size: 1.9rem; font-weight: 800; color: var(--blue2); line-height: 1; }
.ctx-stat-box .sl { font-size: .6rem; text-transform: uppercase; letter-spacing: .07em; color: var(--muted); margin-top: 4px; }
.ctx-stat-box .ss { font-size: .67rem; color: rgba(226,232,240,.4); margin-top: 3px; }
/* Stack badges for section 4 */
.ctx-stack { display: flex; flex-wrap: wrap; gap: .5rem; margin-top: 1rem; }
.ctx-badge { background: var(--card); border: 1px solid var(--bdr); border-radius: 8px; padding: .45rem .8rem; font-size: .7rem; font-weight: 600; color: var(--txt); display: flex; align-items: center; gap: .35rem; }
.ctx-badge .bd { width: 6px; height: 6px; border-radius: 50%; }
/* Architecture in intro */
.ctx-arch-wrap { padding-bottom: 1rem; }
.arch-flow-intro { display: flex; align-items: center; justify-content: center; gap: 0; width: 100%; flex-wrap: nowrap; padding: 4.5rem 0 1rem; }
.arr-i { color: rgba(96,165,250,.4); font-size: 1.2rem; flex-shrink: 0; padding: 0 .3rem; }
.an-i { position: relative; background: rgba(15,23,42,.7); border: 1px solid rgba(71,85,105,.4); border-radius: 14px; padding: 1.1rem .9rem; text-align: center; cursor: pointer; flex: 1; min-width: 0; transition: border-color .25s, background .25s, transform .25s; }
.an-i:hover, .an-i:focus { background: rgba(37,99,235,.1); transform: translateY(-4px); outline: none; }
.an-i .ni { font-size: 1.6rem; margin-bottom: .5rem; }
.an-i .nt { font-size: .75rem; font-weight: 700; color: #e2e8f0; }
.an-i .ns { font-size: .62rem; color: rgba(148,163,184,.7); margin-top: .2rem; }
/* Tooltip */
.arch-tt { position: absolute; bottom: calc(100% + 14px); left: 50%; transform: translateX(-50%) translateY(8px); width: 280px; background: #0f172a; border: 1px solid rgba(37,99,235,.35); border-radius: 12px; padding: 1rem 1.1rem; opacity: 0; pointer-events: none; transition: opacity .22s ease, transform .22s ease; z-index: 200; box-shadow: 0 20px 40px rgba(0,0,0,.6); }
.arch-tt::after { content: ''; position: absolute; top: 100%; left: 50%; transform: translateX(-50%); border: 6px solid transparent; border-top-color: rgba(37,99,235,.35); }
.an-i:hover .arch-tt, .an-i:focus .arch-tt { opacity: 1; transform: translateX(-50%) translateY(0); pointer-events: auto; }
.arch-tt-head { font-size: .72rem; font-weight: 700; color: #fff; margin-bottom: .3rem; }
.arch-tt-sub { font-size: .67rem; color: rgba(148,163,184,.8); line-height: 1.55; margin-bottom: .6rem; }
.arch-tt-img { width: 100%; border-radius: 6px; display: block; margin: .5rem 0; border: 1px solid rgba(71,85,105,.3); }
.arch-tt-link { display: inline-block; font-size: .63rem; font-weight: 600; color: var(--blue2); text-decoration: none; margin-top: .25rem; }
.arch-tt-link:hover { text-decoration: underline; }
/* Problem cards (section 1) */
.ctx-full { display: flex !important; flex-direction: column; align-items: center; grid-template-columns: unset; }
.prob-grid { display: grid; grid-template-columns: repeat(3,1fr); gap: 1.8rem; width: 100%; margin-top: .5rem; }
.prob-card { background: rgba(37,99,235,.07); border: 1px solid rgba(37,99,235,.25); border-radius: 18px; padding: 2.4rem 2rem; transition: border-color .3s, background .3s, transform .3s; }
.prob-card:hover { background: rgba(37,99,235,.13); border-color: rgba(96,165,250,.45); transform: translateY(-3px); }
.prob-icon { font-size: 2.2rem; margin-bottom: 1.2rem; }
.prob-title { font-size: 1rem; font-weight: 700; color: #fff; margin-bottom: .85rem; }
.prob-desc { font-size: .82rem; color: rgba(226,232,240,.65); line-height: 1.78; margin: 0; }
/* CTA */
.intro-cta-wrap { padding: 5rem 3.5rem; background: linear-gradient(to bottom, var(--bg), #050b18); }
.intro-cta-box { max-width: 640px; margin: 0 auto; padding: 3rem 3.5rem; background: linear-gradient(135deg, rgba(37,99,235,.12), rgba(96,165,250,.04)); border: 1px solid rgba(37,99,235,.28); border-radius: 20px; box-shadow: 0 0 80px rgba(37,99,235,.08); text-align: center; }
.intro-cta-box h2 { font-size: 1.7rem; font-weight: 800; color: #fff; margin-bottom: .7rem; }
.intro-cta-box p { font-size: .83rem; color: rgba(226,232,240,.6); line-height: 1.75; margin-bottom: 2rem; }
</style>
</head>
<body>
<nav class="sidebar">
  <div class="sb-logo">
    <div class="t">Field Operations</div>
    <div class="s">Agentic Asset Management</div>
  </div>
  <div class="sb-nav">
    <div class="nav-lbl">Overview</div>
    <div class="nav-item active" data-tab="intro" onclick="showTab('intro',this)">&#9889; Context</div>
    <div class="nav-lbl">Operations</div>
    <div class="nav-item" data-tab="workorders" onclick="showTab('workorders',this)">&#128203; Work Orders</div>
    <div class="nav-item" data-tab="health" onclick="showTab('health',this)">&#128295; Asset Health</div>
    <div class="nav-item" data-tab="livestatus" onclick="showTab('livestatus',this)">&#127973; Live Status</div>
    <div class="nav-lbl">Platform</div>
    <div class="nav-item" data-tab="architecture" onclick="showTab('architecture',this)">&#127959; Architecture</div>
    <div class="nav-item" data-tab="agent" onclick="showTab('agent',this)">&#129302; AI Agent</div>
  </div>
  <div class="sb-foot">
    <div class="live"><div class="dot"></div>Live - Delta Lake + Lakebase</div>
    <div class="db-logo">Powered by Databricks</div>
  </div>
</nav>
<div class="main">
  <div class="topbar">
    <div class="topbar-t">Field Operations Center</div>
    <div class="topbar-r">
      <span class="badge-ch">BRICK-CON CHALLENGE 2026</span>
      <span class="t-time" id="clock">--</span>
    </div>
  </div>
  <div class="content">
    <div class="kpi-row" id="kpiRow" style="display:none">
      <div class="kpi-card"><div class="kpi-ic">&#128203;</div><div><div class="kpi-v" style="color:var(--yellow)" id="kpiOpen">-</div><div class="kpi-l">Open Work Orders</div></div></div>
      <div class="kpi-card"><div class="kpi-ic">&#128680;</div><div><div class="kpi-v" style="color:var(--red)" id="kpiCrit">-</div><div class="kpi-l">Critical Alerts</div></div></div>
      <div class="kpi-card"><div class="kpi-ic">&#9989;</div><div><div class="kpi-v" style="color:var(--green)" id="kpiRes">-</div><div class="kpi-l">Resolved</div></div></div>
      <div class="kpi-card"><div class="kpi-ic">&#128506;</div><div><div class="kpi-v" style="color:#60a5fa" id="kpiSites">-</div><div class="kpi-l">Sites Affected</div></div></div>
    </div>
    <div class="tab-content active" id="tab-intro">
      <div class="intro-scroll" id="introScroll">
        <!-- HERO -->
        <div class="intro-hero" id="introHero">
          <canvas id="intro-canvas"></canvas>
          <div class="hero-overlay"></div>
          <!-- Decorative energy rings -->
          <div class="energy-rings" id="energyRings">
            <div class="ring"></div>
            <div class="ring"></div>
            <div class="ring"></div>
            <svg class="turbine-svg" width="90" height="90" viewBox="0 0 90 90" fill="none">
              <circle cx="45" cy="45" r="5" fill="rgba(96,165,250,.9)"/>
              <ellipse cx="45" cy="22" rx="4.5" ry="14" fill="rgba(96,165,250,.35)" transform="rotate(0,45,45)"/>
              <ellipse cx="45" cy="22" rx="4.5" ry="14" fill="rgba(96,165,250,.35)" transform="rotate(120,45,45)"/>
              <ellipse cx="45" cy="22" rx="4.5" ry="14" fill="rgba(96,165,250,.35)" transform="rotate(240,45,45)"/>
            </svg>
          </div>
          <!-- Hero text (animates in from left like reference) -->
          <div class="hero-content" id="heroContent">
            <div class="hero-overline">Brick-Con Challenge 2026 &middot; Energy &amp; Utilities</div>
            <h1 class="hero-title">
              <span class="hero-hl">Agentic Field Asset</span><br>
              Management &amp;<br>Predictive Maintenance
            </h1>
            <p class="hero-desc">
              AI-powered field operations center built on Databricks.
              From IoT sensor telemetry to AI-generated Smart Work Orders,
              getting field teams the right information before they leave the depot.
            </p>
            <div class="hero-stats">
              <div><div class="hero-stat-v" id="hs1">0</div><div class="hero-stat-l">Assets Online</div></div>
              <div><div class="hero-stat-v" id="hs2">0K+</div><div class="hero-stat-l">Readings / day</div></div>
              <div><div class="hero-stat-v" id="hs3">0</div><div class="hero-stat-l">AI Work Orders</div></div>
            </div>
            <button class="hero-btn" onclick="goToWO()">
              Explore the Demo <span class="arr">&#8594;</span>
            </button>
          </div>
          <div class="scroll-hint" id="scrollHint">
            <span>Scroll</span><div class="scroll-line"></div>
          </div>
        </div>
        <!-- CONTEXT BODY -->
        <div class="intro-body">
          <div class="ctx-wrap">
            <!-- Section 1: The Problem -->
            <div class="ctx-section ctx-full" data-ctx id="ctx1">
              <div class="ctx-tag" style="text-align:center;margin-bottom:1.4rem">Energy &amp; Utilities &middot; Field Operations</div>
              <h2 class="ctx-h" style="text-align:center;margin-bottom:2.4rem">Three problems draining field operations today</h2>
              <div class="prob-grid">
                <div class="prob-card">
                  <div class="prob-icon">&#9888;</div>
                  <div class="prob-title">The "Preventive" Waste</div>
                  <p class="prob-desc">Fixed maintenance schedules are inefficient — technicians often replace healthy parts unnecessarily or, worse, arrive after a critical failure has already occurred.</p>
                </div>
                <div class="prob-card">
                  <div class="prob-icon">&#128196;</div>
                  <div class="prob-title">The Context Gap</div>
                  <p class="prob-desc">Field workers often arrive at a remote site only to realize they lack the specific parts or the correct manual version for that asset\'s serial number.</p>
                </div>
                <div class="prob-card">
                  <div class="prob-icon">&#128100;</div>
                  <div class="prob-title">Resource Strain</div>
                  <p class="prob-desc">Specialized technicians are scarce; sending them on "ghost" calls or unprepared missions is a major operational drain that compounds across the fleet.</p>
                </div>
              </div>
            </div>
            <!-- Section 2: The Solution -->
            <div class="ctx-section" data-ctx id="ctx2">
              <div class="ctx-text">
                <div class="ctx-tag">Databricks &middot; Single Source of Truth &middot; Agentic AI</div>
                <h2 class="ctx-h">From raw telemetry to autonomous action</h2>
                <p class="ctx-p">Databricks transforms field operations by turning raw sensor telemetry into autonomous action. By unifying streaming IoT data with asset history into a Single Source of Truth, the platform enables Predictive Maintenance agents that cut unplanned downtime — instead of just alerting a human, the agent uses Generative AI as a reasoning engine to analyze technical manuals and historical logs.</p>
                <p class="ctx-p" style="margin-top:.8rem">Technicians receive a pre-diagnosed <strong>Smart Work Order</strong> — including required parts and step-by-step instructions — before they even leave the depot.</p>
              </div>
              <div class="ctx-vis">
                <div class="ctx-stat-grid">
                  <div class="ctx-stat-box"><div class="sv" style="color:var(--green)">-25%</div><div class="sl">Unplanned Downtime</div><div class="ss">predictive vs reactive</div></div>
                  <div class="ctx-stat-box"><div class="sv">500K+</div><div class="sl">Telemetry points/day</div><div class="ss">unified in Delta Lake</div></div>
                  <div class="ctx-stat-box"><div class="sv" style="color:var(--blue2)">1 Shot</div><div class="sl">Smart Work Order</div><div class="ss">parts + instructions pre-loaded</div></div>
                  <div class="ctx-stat-box"><div class="sv" style="color:var(--yellow)">0</div><div class="sl">Ghost Calls</div><div class="ss">context delivered before dispatch</div></div>
                </div>
              </div>
            </div>
            <!-- Section: Architecture -->
            <div class="ctx-section ctx-full ctx-arch-wrap" data-ctx id="ctx-arch">
              <div class="ctx-tag" style="text-align:center;margin-bottom:1.2rem">End-to-End Architecture</div>
              <h2 class="ctx-h" style="text-align:center;margin-bottom:2.6rem">How data flows from asset to action</h2>
              <div class="arch-flow-intro">
                <div class="an-i" tabindex="0">
                  <div class="ni">&#128225;</div>
                  <div class="nt">IoT Sensors</div>
                  <div class="ns">Raw telemetry</div>
                  <div class="arch-tt">
                    <div class="arch-tt-head">Raw Sensor Data</div>
                    <div class="arch-tt-sub">Streaming telemetry stored as JSON in UC Volume before ingestion</div>
                    <a class="arch-tt-link" href="https://fevm-brickcon-field-ops.cloud.databricks.com/explore/data/volumes/brickcon_field_ops_catalog/field_operations/raw_data" target="_blank">raw_data/telemetry/sensor_telemetry.json &#8599;</a>
                  </div>
                </div>
                <div class="arr-i">&#8594;</div>
                <div class="an-i" tabindex="0">
                  <div class="ni">&#128230;</div>
                  <div class="nt">UC Volume</div>
                  <div class="ns">JSON + CSV + PDF</div>
                  <div class="arch-tt">
                    <div class="arch-tt-head">Raw Files in Volume</div>
                    <div class="arch-tt-sub">Sensor JSON, maintenance CSVs and technical manual PDFs stored in Unity Catalog Volume</div>
                    <a class="arch-tt-link" href="https://fevm-brickcon-field-ops.cloud.databricks.com/explore/data/volumes/brickcon_field_ops_catalog/field_operations/raw_data" target="_blank">raw_data volume &#8599;</a>
                  </div>
                </div>
                <div class="arr-i">&#8594;</div>
                <div class="an-i" style="border-color:rgba(37,99,235,.5)" tabindex="0">
                  <div class="ni">&#9889;</div>
                  <div class="nt">Lakeflow Pipeline</div>
                  <div class="ns">Bronze &#8594; Silver &#8594; Gold</div>
                  <div class="arch-tt arch-tt-img-wrap">
                    <div class="arch-tt-head">Declarative Pipeline</div>
                    <img class="arch-tt-img" src="__PIPELINE__" alt="Lakeflow Pipeline">
                    <a class="arch-tt-link" href="https://fevm-brickcon-field-ops.cloud.databricks.com/pipelines" target="_blank">field_ops_predictive_maintenance &#8599;</a>
                  </div>
                </div>
                <div class="arr-i">&#8594;</div>
                <div class="an-i" style="border-color:rgba(34,197,94,.5)" tabindex="0">
                  <div class="ni">&#128452;</div>
                  <div class="nt">Delta Lake</div>
                  <div class="ns">8 governed tables</div>
                  <div class="arch-tt arch-tt-img-wrap">
                    <div class="arch-tt-head">Unity Catalog</div>
                    <img class="arch-tt-img" src="__CATALOG__" alt="Unity Catalog">
                    <a class="arch-tt-link" href="https://fevm-brickcon-field-ops.cloud.databricks.com/explore/data/brickcon_field_ops_catalog/field_operations" target="_blank">brickcon_field_ops_catalog &#8599;</a>
                  </div>
                </div>
                <div class="arr-i">&#8594;</div>
                <div class="an-i" style="border-color:rgba(168,85,247,.5)" tabindex="0">
                  <div class="ni">&#129302;</div>
                  <div class="nt">AI Agent</div>
                  <div class="ns">Claude 3.7 Sonnet</div>
                  <div class="arch-tt arch-tt-img-wrap">
                    <div class="arch-tt-head">MLflow Experiment Tracking</div>
                    <img class="arch-tt-img" src="__MLFLOW__" alt="MLflow">
                    <a class="arch-tt-link" href="https://fevm-brickcon-field-ops.cloud.databricks.com/ml/experiments" target="_blank">field_ops_agent experiment &#8599;</a>
                  </div>
                </div>
                <div class="arr-i">&#8594;</div>
                <div class="an-i" style="border-color:rgba(245,158,11,.5)" tabindex="0">
                  <div class="ni">&#128241;</div>
                  <div class="nt">Field App</div>
                  <div class="ns">Smart Work Orders</div>
                  <div class="arch-tt arch-tt-img-wrap">
                    <div class="arch-tt-head">AI-Generated Work Orders</div>
                    <img class="arch-tt-img" src="__WOTABLE__" alt="Work Orders">
                    <a class="arch-tt-link" href="https://fevm-brickcon-field-ops.cloud.databricks.com/explore/data/brickcon_field_ops_catalog/field_operations/field_work_orders" target="_blank">field_work_orders table &#8599;</a>
                  </div>
                </div>
              </div>
            </div>
            <!-- Section 3: AI Agent -->
            <div class="ctx-section" data-ctx id="ctx3">
              <div class="ctx-vis ctx-img-card">
                <div class="ctx-img-lbl"><div class="dot" style="background:var(--yellow)"></div>Delta Table &middot; field_work_orders &middot; Claude 3.7 Sonnet</div>
                <img src="__WOTABLE__" alt="Smart Work Orders">
              </div>
              <div class="ctx-text">
                <div class="ctx-tag">Claude 3.7 Sonnet &middot; MLflow &middot; Agent Bricks</div>
                <h2 class="ctx-h">Intelligent agents that act, not just report</h2>
                <p class="ctx-p">When the Gold layer surfaces a critical alert, an AI agent powered by Claude 3.7 Sonnet via Databricks Model Serving generates a complete Smart Work Order - including parts list, safety checklist, and step-by-step repair procedure - directly from sensor context and historical maintenance data.</p>
                <ul class="ctx-ul">
                  <li>Reads gold_critical_alerts from Delta Lake automatically</li>
                  <li>Calls Claude 3.7 Sonnet with full asset context and failure pattern</li>
                  <li>Generates structured Smart Work Orders with complete repair guidance</li>
                  <li>MLflow tracks all agent runs for quality monitoring and audit</li>
                </ul>
              </div>
            </div>
            <!-- Section 4: Live Operations + Stack -->
            <div class="ctx-section rev" data-ctx id="ctx4">
              <div class="ctx-text">
                <div class="ctx-tag">Databricks Apps &middot; Lakebase &middot; Real-time</div>
                <h2 class="ctx-h">Field operators connected in real time</h2>
                <p class="ctx-p">Field technicians and operations managers access this live dashboard built entirely on Databricks Apps. Work orders from Delta Lake feed the operations view while Lakebase serverless PostgreSQL stores real-time turbine status including power output, wind speed, and technician assignments.</p>
                <ul class="ctx-ul">
                  <li>Work Orders: AI-generated, updated in real time from Delta Lake</li>
                  <li>Asset Health: 24h fleet health scores across all turbines</li>
                  <li>Live Status: real-time power and RPM data from Lakebase PostgreSQL</li>
                  <li>Fully deployed on Databricks - no external infrastructure needed</li>
                </ul>
                <div class="ctx-stack">
                  <div class="ctx-badge"><div class="bd" style="background:var(--blue)"></div>Delta Lake</div>
                  <div class="ctx-badge"><div class="bd" style="background:var(--blue2)"></div>Lakeflow</div>
                  <div class="ctx-badge"><div class="bd" style="background:var(--green)"></div>Unity Catalog</div>
                  <div class="ctx-badge"><div class="bd" style="background:#a855f7"></div>Claude 3.7 Sonnet</div>
                  <div class="ctx-badge"><div class="bd" style="background:var(--yellow)"></div>MLflow</div>
                  <div class="ctx-badge"><div class="bd" style="background:var(--muted)"></div>Lakebase</div>
                </div>
              </div>
              <div class="ctx-vis ctx-img-card">
                <div class="ctx-img-lbl"><div class="dot" style="background:var(--green)"></div>Unity Catalog &middot; brickcon_field_ops_catalog</div>
                <img src="__CATALOG__" alt="Unity Catalog">
              </div>
            </div>
          </div>
          <!-- CTA -->
          <div class="intro-cta-wrap">
            <div class="intro-cta-box">
              <div style="font-size:2.2rem;margin-bottom:.8rem">&#9889;</div>
              <h2>Ready to explore the demo?</h2>
              <p>Navigate through Work Orders, Asset Health, and Live Status to see the full agentic field operations system in action on Databricks.</p>
              <button class="hero-btn" onclick="goToWO()">Explore Work Orders <span class="arr">&#8594;</span></button>
            </div>
          </div>
        </div>
      </div>
    </div>
    <div class="tab-content" id="tab-workorders">
      <div class="sec-hdr"><div class="sec-t">Active Work Orders</div><button class="ref-btn" onclick="loadWO()">Refresh</button></div>
      <div class="wo-list" id="woList"><div class="loading"><span class="sp"></span>Syncing with Delta Lake...</div></div>
    </div>
    <div class="tab-content" id="tab-health">
      <div class="sec-hdr"><div class="sec-t">Fleet Health - Last 24 Hours</div><button class="ref-btn" onclick="loadHealth()">Refresh</button></div>
      <div class="asset-grid" id="assetGrid"><div class="loading"><span class="sp"></span>Loading fleet health...</div></div>
    </div>
    <div class="tab-content" id="tab-livestatus">
      <div class="sec-hdr">
        <div>
          <div class="sec-t">Live Asset Status - Lakebase (PostgreSQL)</div>
          <div style="font-size:.67rem;color:var(--muted);margin-top:2px">Real-time turbine state stored in Databricks Lakebase &middot; Auto-refresh every 15s</div>
        </div>
        <button class="ref-btn" onclick="loadLiveStatus()">Refresh</button>
      </div>
      <div class="kpi-row" style="margin-bottom:1.1rem">
        <div class="kpi-card"><div class="kpi-ic">&#9889;</div><div><div class="kpi-v" style="color:var(--green)" id="lsTotal">-</div><div class="kpi-l">Total Turbines</div></div></div>
        <div class="kpi-card"><div class="kpi-ic">&#9989;</div><div><div class="kpi-v" style="color:var(--green)" id="lsOp">-</div><div class="kpi-l">Operational</div></div></div>
        <div class="kpi-card"><div class="kpi-ic">&#128680;</div><div><div class="kpi-v" style="color:var(--red)" id="lsAlert">-</div><div class="kpi-l">Alerts</div></div></div>
        <div class="kpi-card"><div class="kpi-ic">&#127981;</div><div><div class="kpi-v" style="color:var(--blue2)" id="lsPower">-</div><div class="kpi-l">Total MW Output</div></div></div>
      </div>
      <div class="ls-grid" id="lsGrid"><div class="loading"><span class="sp"></span>Connecting to Lakebase...</div></div>
    </div>
    <div class="tab-content" id="tab-architecture">
      <div class="sec-t" style="margin-bottom:1.1rem">Solution Architecture - Agentic Field Asset Management</div>
      <div class="arch-flow">
        <div class="an"><div class="ni">&#128225;</div><div class="nt">IoT Sensors</div><div class="ns">100 Turbines</div></div>
        <div class="arr">&#8594;</div>
        <div class="an"><div class="ni">&#128230;</div><div class="nt">UC Volume</div><div class="ns">JSON + CSV + PDF</div></div>
        <div class="arr">&#8594;</div>
        <div class="an" style="border-color:rgba(37,99,235,.4)"><div class="ni">&#9889;</div><div class="nt">Lakeflow Pipeline</div><div class="ns">Bronze-Silver-Gold</div></div>
        <div class="arr">&#8594;</div>
        <div class="an" style="border-color:rgba(34,197,94,.4)"><div class="ni">&#128452;</div><div class="nt">Delta Lake</div><div class="ns">Anomaly Detection</div></div>
        <div class="arr">&#8594;</div>
        <div class="an" style="border-color:rgba(168,85,247,.4)"><div class="ni">&#129302;</div><div class="nt">AI Agent</div><div class="ns">Claude 3.7 Sonnet</div></div>
        <div class="arr">&#8594;</div>
        <div class="an" style="border-color:rgba(245,158,11,.4)"><div class="ni">&#128241;</div><div class="nt">Field App</div><div class="ns">Technician</div></div>
      </div>
      <div class="arch-imgs">
        <div class="aic"><div class="ail"><div class="d" style="background:var(--blue2)"></div>Lakeflow Pipeline - field_ops_predictive_maintenance</div><img src="__PIPELINE__" alt="Pipeline"></div>
        <div class="aic"><div class="ail"><div class="d" style="background:var(--green)"></div>Unity Catalog - brickcon_field_ops_catalog - 8 tables</div><img src="__CATALOG__" alt="Catalog"></div>
        <div class="aic"><div class="ail"><div class="d" style="background:var(--yellow)"></div>Delta Table - field_work_orders - AI Smart Work Orders</div><img src="__WOTABLE__" alt="Work Orders Table"></div>
        <div class="aic"><div class="ail"><div class="d" style="background:#a855f7"></div>MLflow - field_ops_agent - Claude 3.7 Sonnet Tracking</div><img src="__MLFLOW__" alt="MLflow"></div>
      </div>
    </div>
    <div class="tab-content" id="tab-agent">
      <div class="sec-t" style="margin-bottom:1.1rem">AI Field Operations Agent</div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:.9rem;margin-bottom:1.25rem">
        <div class="kpi-card" style="flex-direction:column;align-items:flex-start;gap:.4rem">
          <div style="font-size:.62rem;text-transform:uppercase;letter-spacing:.08em;color:var(--muted)">Model Endpoint</div>
          <div style="font-size:1rem;font-weight:700;color:#fff">databricks-claude-3-7-sonnet</div>
          <div style="font-size:.72rem;color:var(--muted)">Anthropic Claude via Databricks Model Serving</div>
        </div>
        <div class="kpi-card" style="flex-direction:column;align-items:flex-start;gap:.4rem">
          <div style="font-size:.62rem;text-transform:uppercase;letter-spacing:.08em;color:var(--muted)">Agent Workflow</div>
          <div style="font-size:.8rem;color:var(--txt);line-height:1.7">
            1. Read <code>gold_critical_alerts</code><br>
            2. Lookup repair procedure by model and failure type<br>
            3. Call Claude 3.7 Sonnet to generate Smart Work Order<br>
            4. Write to <code>field_work_orders</code> Delta table
          </div>
        </div>
      </div>
      <div class="aic" style="margin-bottom:.9rem"><div class="ail"><div class="d" style="background:#a855f7"></div>MLflow Experiment Tracking - field_ops_agent</div><img src="__MLFLOW__" alt="MLflow"></div>
      <div class="aic"><div class="ail"><div class="d" style="background:var(--yellow)"></div>Output - Smart Work Orders generated by Claude AI</div><img src="__WOTABLE__" alt="Work Orders"></div>
    </div>
  </div>
</div>
<div class="toast" id="toast"></div>
<script>
setInterval(function() {
  document.getElementById('clock').textContent = new Date().toLocaleTimeString('fr-FR', {hour:'2-digit',minute:'2-digit',second:'2-digit'});
}, 1000);

function showTab(name, el) {
  document.querySelectorAll('.tab-content').forEach(function(t) { t.classList.remove('active'); });
  document.querySelectorAll('.nav-item').forEach(function(n) { n.classList.remove('active'); });
  document.getElementById('tab-' + name).classList.add('active');
  if (el) el.classList.add('active');
  if (name === 'health' && !healthLoaded) loadHealth();
  if (name === 'livestatus' && !lsLoaded) loadLiveStatus();
  document.getElementById('kpiRow').style.display = name === 'intro' ? 'none' : '';
}

function toast(msg) {
  var t = document.getElementById('toast');
  t.textContent = msg;
  t.classList.add('show');
  setTimeout(function() { t.classList.remove('show'); }, 3000);
}

function esc(v) {
  return String(v || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');
}

function sevBadge(s) {
  return s === 'CRITICAL' ? '<span class="bdg bdg-cr">Critical</span>' : '<span class="bdg bdg-wa">Warning</span>';
}

function stBadge(s) {
  if (s === 'RESOLVED' || s === 'CANCELLED') return '<span class="bdg bdg-re">' + s + '</span>';
  if (s === 'IN_PROGRESS') return '<span class="bdg bdg-ip">In Progress</span>';
  return '<span class="bdg bdg-op">Open</span>';
}

var woOpenState = {};
var woCkState   = {};

function tog(i) {
  var body = document.getElementById('b' + i);
  body.classList.toggle('open');
  if (woIds[i]) woOpenState[woIds[i]] = body.classList.contains('open');
}

function saveCkState() {
  document.querySelectorAll('[data-ck-key]').forEach(function(el) {
    woCkState[el.getAttribute('data-ck-key')] = el.checked;
  });
}

function restoreWOState() {
  woIds.forEach(function(id, i) {
    if (woOpenState[id]) {
      var body = document.getElementById('b' + i);
      if (body) body.classList.add('open');
    }
  });
  document.querySelectorAll('[data-ck-key]').forEach(function(el) {
    var key = el.getAttribute('data-ck-key');
    if (woCkState[key]) el.checked = true;
  });
}

function updWO(i) {
  var id = woIds[i];
  var status = document.getElementById('sl' + i).value;
  var tech = document.getElementById('tc' + i).value;
  fetch('/api/update-work-order', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({work_order_id:id,status:status,technician:tech})})
    .then(function(r) { return r.json(); })
    .then(function(d) { if (d.ok) { toast('Updated: ' + id); loadWO(true); } else toast('Error: ' + (d.error||'?')); });
}

var woIds = [];

function renderWO(wos) {
  woIds = wos.map(function(w) { return w.work_order_id; });
  document.getElementById('kpiOpen').textContent = wos.filter(function(w){return w.status==='OPEN';}).length;
  document.getElementById('kpiCrit').textContent = wos.filter(function(w){return w.severity==='CRITICAL';}).length;
  document.getElementById('kpiRes').textContent  = wos.filter(function(w){return w.status==='RESOLVED'||w.status==='CANCELLED';}).length;
  document.getElementById('kpiSites').textContent = new Set(wos.map(function(w){return w.site;})).size;

  var html = '';
  for (var i = 0; i < wos.length; i++) {
    var w = wos[i];
    var isRes = w.status === 'RESOLVED' || w.status === 'CANCELLED';
    var cc = isRes ? 'resolved' : (w.severity === 'CRITICAL' ? 'critical' : '');
    var icon = w.severity === 'CRITICAL' ? '&#128680;' : '&#9888;';
    var vib  = parseFloat(w.max_vibration_hz || 0).toFixed(1);
    var temp = parseFloat(w.max_temperature_c || 0).toFixed(1);
    var vd   = (parseFloat(vib) - 80).toFixed(1);
    var td   = (parseFloat(temp) - 90).toFixed(1);
    var vibColor  = parseFloat(vib) > 90 ? 'var(--red)' : 'var(--yellow)';
    var tempColor = parseFloat(temp) > 100 ? 'var(--red)' : 'var(--yellow)';

    var rawSum = (w.ai_repair_summary || '').replace(/[#*`]/g, '').trim();
    var sumHtml = esc(rawSum.length > 600 ? rawSum.substring(0,600) + '...' : rawSum);

    var ckItems = [];
    try { ckItems = JSON.parse(w.safety_checklist || '[]'); } catch(e) {}
    var parts = (w.parts_list || '').split(', ').filter(Boolean);

    var opts = '';
    var statusOpts = ['OPEN','IN_PROGRESS','RESOLVED','CANCELLED'];
    for (var j = 0; j < statusOpts.length; j++) {
      opts += '<option value="' + statusOpts[j] + '"' + (statusOpts[j] === w.status ? ' selected' : '') + '>' + statusOpts[j] + '</option>';
    }

    var partsHtml = '';
    if (parts.length) {
      partsHtml = '<div class="parts">';
      for (var p = 0; p < parts.length; p++) partsHtml += '<span class="pill">' + esc(parts[p]) + '</span>';
      partsHtml += '</div>';
    }

    var aiHtml = '';
    if (rawSum) aiHtml = '<div class="ai-box"><div class="ai-lbl">AI Smart Work Order - Claude 3.7 Sonnet</div><div class="ai-txt">' + sumHtml + '</div></div>';

    var ckHtml = '';
    if (ckItems.length) {
      ckHtml = '<div class="ck-list">';
      for (var c = 0; c < ckItems.length; c++) { var ckKey = esc(w.work_order_id) + '_' + c; ckHtml += '<label class="ck-item"><input type="checkbox" data-ck-key="' + ckKey + '"><span>' + esc(ckItems[c]) + '</span></label>'; }
      ckHtml += '</div>';
    }

    html += '<div class="wo-card ' + cc + '">';
    html += '<div class="wo-hdr" onclick="tog(' + i + ')">';
    html += '<div><div class="wo-tt">' + icon + ' ' + esc(w.asset_id) + ' - ' + esc(w.failure_type) + '</div>';
    html += '<div class="wo-mt">' + esc(w.site) + ' &middot; ' + esc(w.model) + ' &middot; ' + esc(w.work_order_id) + '</div></div>';
    html += '<div class="wo-bgs">' + sevBadge(w.severity) + stBadge(w.status) + '<span style="color:var(--muted)">&#9662;</span></div>';
    html += '</div>';
    html += '<div class="wo-body" id="b' + i + '">';
    html += '<div class="wo-grid">';
    html += '<div class="mbox"><div class="mv" style="color:' + vibColor + '">' + vib + ' Hz</div><div class="ml">Max Vibration</div><div class="md">' + (parseFloat(vd) > 0 ? '+' : '') + vd + ' Hz vs 80Hz</div></div>';
    html += '<div class="mbox"><div class="mv" style="color:' + tempColor + '">' + temp + ' &deg;C</div><div class="ml">Max Temperature</div><div class="md">' + (parseFloat(td) > 0 ? '+' : '') + td + ' &deg;C vs 90&deg;C</div></div>';
    html += '</div>';
    html += partsHtml + aiHtml + ckHtml;
    html += '<div class="su">';
    html += '<div class="fg"><div class="fl">Status</div><select id="sl' + i + '">' + opts + '</select></div>';
    html += '<div class="fg"><div class="fl">Technician</div><input type="text" id="tc' + i + '" value="' + esc(w.assigned_technician) + '" placeholder="Name"></div>';
    html += '<button class="btn-upd" onclick="updWO(' + i + ')">Update</button>';
    html += '</div></div></div>';
  }
  document.getElementById('woList').innerHTML = html;
  restoreWOState();
}

function loadWO(silent) {
  if (!silent) document.getElementById('woList').innerHTML = '<div class="loading"><span class="sp"></span>Syncing with Delta Lake...</div>';
  fetch('/api/work-orders')
    .then(function(r) { return r.json(); })
    .then(function(d) {
      if (d.error) { document.getElementById('woList').innerHTML = '<div class="loading">Error: ' + esc(d.error) + '</div>'; return; }
      saveCkState();
      renderWO(d);
    })
    .catch(function() { if (!silent) document.getElementById('woList').innerHTML = '<div class="loading">Connection error</div>'; });
}

var healthLoaded = false;
function loadHealth() {
  healthLoaded = true;
  document.getElementById('assetGrid').innerHTML = '<div class="loading"><span class="sp"></span>Loading fleet health...</div>';
  fetch('/api/asset-health')
    .then(function(r) { return r.json(); })
    .then(function(d) {
      if (d.error) { document.getElementById('assetGrid').innerHTML = '<div class="loading">Error: ' + esc(d.error) + '</div>'; return; }
      var html = '';
      for (var i = 0; i < d.length; i++) {
        var a = d[i];
        var score = parseFloat(a.health_score || 0).toFixed(0);
        var anomRate = parseFloat(a.anomaly_rate_pct || 0).toFixed(1);
        var color = score > 70 ? 'var(--green)' : score > 40 ? 'var(--yellow)' : 'var(--red)';
        html += '<div class="ac">';
        html += '<div class="ac-t">' + esc(a.asset_id) + '</div>';
        html += '<div class="ac-md">' + esc(a.model) + ' &middot; ' + esc(a.site) + '</div>';
        html += '<div class="pb-l"><span>Health Score</span><span style="color:' + color + '">' + score + '%</span></div>';
        html += '<div class="pb"><div class="pb-bar" style="width:' + score + '%;background:' + color + '"></div></div>';
        html += '<div class="pb-l"><span>Anomaly Rate</span><span style="color:var(--yellow)">' + anomRate + '%</span></div>';
        html += '<div class="pb"><div class="pb-bar" style="width:' + Math.min(100,anomRate) + '%;background:var(--yellow)"></div></div>';
        html += '</div>';
      }
      document.getElementById('assetGrid').innerHTML = html;
    })
    .catch(function() { document.getElementById('assetGrid').innerHTML = '<div class="loading">Connection error</div>'; });
}

/* ── Intro / Context animations ─────────────────────────────── */
function goToWO() {
  var el = document.querySelector('[data-tab="workorders"]');
  showTab('workorders', el);
}

function initIntro() {
  initParticleCanvas();
  initHeroScroll();
  initCtxObserver();
  animateHeroCounters();
}

function initParticleCanvas() {
  var canvas = document.getElementById('intro-canvas');
  if (!canvas) return;
  var ctx = canvas.getContext('2d');
  var COUNT = 75, CONN = 130;
  var particles = [];

  function resize() {
    canvas.width  = canvas.offsetWidth;
    canvas.height = canvas.offsetHeight;
    particles = [];
    for (var i = 0; i < COUNT; i++) {
      particles.push({
        x:  Math.random() * canvas.width,
        y:  Math.random() * canvas.height,
        vx: (Math.random() - 0.5) * 0.32,
        vy: (Math.random() - 0.5) * 0.32,
        r:  Math.random() * 1.4 + 0.6
      });
    }
  }
  resize();
  window.addEventListener('resize', resize);

  function draw() {
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    /* connections */
    for (var i = 0; i < COUNT; i++) {
      var p = particles[i];
      p.x += p.vx; p.y += p.vy;
      if (p.x < 0 || p.x > canvas.width)  p.vx *= -1;
      if (p.y < 0 || p.y > canvas.height) p.vy *= -1;
      for (var j = i + 1; j < COUNT; j++) {
        var q = particles[j];
        var dx = p.x - q.x, dy = p.y - q.y;
        var d  = Math.sqrt(dx * dx + dy * dy);
        if (d < CONN) {
          var a = (1 - d / CONN) * 0.22;
          ctx.beginPath();
          ctx.moveTo(p.x, p.y);
          ctx.lineTo(q.x, q.y);
          ctx.strokeStyle = "rgba(37,99,235," + a + ")";
          ctx.lineWidth = 0.55;
          ctx.stroke();
        }
      }
    }
    /* nodes with glow */
    ctx.shadowBlur = 10;
    ctx.shadowColor = "rgba(96,165,250,0.55)";
    ctx.fillStyle   = "rgba(96,165,250,0.75)";
    for (var i = 0; i < COUNT; i++) {
      ctx.beginPath();
      ctx.arc(particles[i].x, particles[i].y, particles[i].r, 0, 6.283);
      ctx.fill();
    }
    ctx.shadowBlur = 0;
    requestAnimationFrame(draw);
  }
  draw();
}

function initHeroScroll() {
  var scroll   = document.getElementById('introScroll');
  var canvas   = document.getElementById('intro-canvas');
  var content  = document.getElementById('heroContent');
  var hint     = document.getElementById('scrollHint');
  var rings    = document.getElementById('energyRings');
  if (!scroll) return;
  scroll.addEventListener('scroll', function() {
    var y = scroll.scrollTop;
    if (canvas)  { canvas.style.filter = "blur(" + Math.min(y / 14, 18) + "px)"; canvas.style.opacity = Math.max(1 - y / 380, 0.08); }
    if (content) { content.style.opacity = Math.max(1 - y / 220, 0); content.style.transform = "translateY(" + (y / 4.5) + "px)"; }
    if (hint)    { hint.style.opacity = Math.max(1 - y / 90, 0); }
    if (rings)   { rings.style.opacity = Math.max(1 - y / 280, 0); }
  });
}

function initCtxObserver() {
  var obs = new IntersectionObserver(function(entries) {
    entries.forEach(function(e) { if (e.isIntersecting) e.target.classList.add('vis'); });
  }, { threshold: 0.12, rootMargin: '0px 0px -50px 0px' });
  document.querySelectorAll('[data-ctx]').forEach(function(el) { obs.observe(el); });
}

function animateHeroCounters() {
  function countUp(id, target, suffix, ms) {
    var el = document.getElementById(id);
    if (!el) return;
    var val = 0, step = target / (ms / 16);
    var t = setInterval(function() {
      val = Math.min(val + step, target);
      el.textContent = Math.floor(val) + suffix;
      if (val >= target) clearInterval(t);
    }, 16);
  }
  setTimeout(function() { countUp('hs1', 20, '+', 1100); }, 500);
  setTimeout(function() { countUp('hs2', 500, 'K+', 1300); }, 700);
  setTimeout(function() { countUp('hs3', 5, '', 900); }, 900);
}

var lsLoaded    = false;
var lsData      = [];
var lsOpenState = {};
var lsFormState = {};

function saveLsFormState() {
  lsData.forEach(function(t, i) {
    var editEl = document.getElementById('lse' + i);
    if (!editEl) return;
    var isOpen = editEl.classList.contains('open');
    lsOpenState[t.asset_id] = isOpen;
    if (isOpen) {
      lsFormState[t.asset_id] = {
        state: document.getElementById('lsSt' + i) ? document.getElementById('lsSt' + i).value : t.operational_state,
        tech:  document.getElementById('lsTc' + i) ? document.getElementById('lsTc' + i).value : '',
        notes: document.getElementById('lsNo' + i) ? document.getElementById('lsNo' + i).value : ''
      };
    }
  });
}

function restoreLsState() {
  lsData.forEach(function(t, i) {
    var editEl = document.getElementById('lse' + i);
    if (!editEl) return;
    if (lsOpenState[t.asset_id]) {
      editEl.classList.add('open');
      var saved = lsFormState[t.asset_id];
      if (saved) {
        var st = document.getElementById('lsSt' + i); if (st) st.value = saved.state;
        var tc = document.getElementById('lsTc' + i); if (tc) tc.value = saved.tech;
        var no = document.getElementById('lsNo' + i); if (no) no.value = saved.notes;
      }
    }
  });
}

function loadLiveStatus(silent) {
  lsLoaded = true;
  if (!silent) document.getElementById('lsGrid').innerHTML = '<div class="loading"><span class="sp"></span>Connecting to Lakebase...</div>';
  fetch('/api/live-status')
    .then(function(r) { return r.json(); })
    .then(function(d) {
      if (d.error) { document.getElementById('lsGrid').innerHTML = '<div class="loading">Error: ' + esc(d.error) + '</div>'; return; }
      saveLsFormState();
      lsData = d;
      renderLiveStatus(d);
      restoreLsState();
    })
    .catch(function() { if (!silent) document.getElementById('lsGrid').innerHTML = '<div class="loading">Connection error</div>'; });
}

function renderLiveStatus(data) {
  var ops   = data.filter(function(t) { return t.operational_state === 'OPERATIONAL'; });
  var alerts = data.filter(function(t) { return t.operational_state === 'ALERT'; });
  var totalPower = data.reduce(function(s, t) { return s + (parseFloat(t.current_power_kw) || 0); }, 0);
  document.getElementById('lsTotal').textContent = data.length;
  document.getElementById('lsOp').textContent    = ops.length;
  document.getElementById('lsAlert').textContent = alerts.length;
  document.getElementById('lsPower').textContent = (totalPower / 1000).toFixed(1) + ' MW';
  var stateOpts = ['OPERATIONAL', 'MAINTENANCE', 'ALERT', 'OFFLINE'];
  var html = '';
  for (var i = 0; i < data.length; i++) {
    var t = data[i];
    var stCls   = t.operational_state === 'ALERT' ? 'alert' : t.operational_state === 'MAINTENANCE' ? 'maintenance' : t.operational_state === 'OFFLINE' ? 'offline' : '';
    var stColor = t.operational_state === 'ALERT' ? 'var(--red)' : t.operational_state === 'MAINTENANCE' ? 'var(--blue2)' : t.operational_state === 'OFFLINE' ? 'var(--muted)' : 'var(--green)';
    var power = t.current_power_kw ? parseFloat(t.current_power_kw).toFixed(0) : '0';
    var wind  = t.wind_speed_ms    ? parseFloat(t.wind_speed_ms).toFixed(1)    : '--';
    var rpm   = t.rotor_rpm        ? parseFloat(t.rotor_rpm).toFixed(1)        : '--';
    var temp  = t.temperature_c    ? parseFloat(t.temperature_c).toFixed(1)    : '--';
    var hb    = t.last_heartbeat   ? new Date(t.last_heartbeat).toLocaleTimeString('fr-FR') : '--';
    var tempColor = (parseFloat(temp) > 25) ? 'var(--yellow)' : 'var(--txt)';
    var optsHtml = '';
    for (var j = 0; j < stateOpts.length; j++) {
      optsHtml += '<option value="' + stateOpts[j] + '"' + (stateOpts[j] === t.operational_state ? ' selected' : '') + '>' + stateOpts[j] + '</option>';
    }
    html += '<div class="ls-card ' + stCls + '">';
    html += '<div class="ls-t">' + esc(t.asset_name) + '</div>';
    html += '<div class="ls-s">' + esc(t.site) + '</div>';
    html += '<div style="font-size:.7rem;font-weight:700;color:' + stColor + ';margin:.3rem 0">' + esc(t.operational_state) + '</div>';
    html += '<div class="ls-vals">';
    html += '<div class="ls-v"><div class="ls-vv" style="color:var(--blue2)">' + power + '</div><div class="ls-vl">kW</div></div>';
    html += '<div class="ls-v"><div class="ls-vv">' + wind + '</div><div class="ls-vl">m/s wind</div></div>';
    html += '<div class="ls-v"><div class="ls-vv">' + rpm + '</div><div class="ls-vl">RPM</div></div>';
    html += '<div class="ls-v"><div class="ls-vv" style="color:' + tempColor + '">' + temp + '&#176;C</div><div class="ls-vl">temp</div></div>';
    html += '</div>';
    html += '<div class="ls-hb">Heartbeat: ' + hb + '</div>';
    if (t.technician_onsite) html += '<div style="font-size:.67rem;color:var(--yellow);margin-bottom:.3rem">&#128296; ' + esc(t.technician_onsite) + '</div>';
    if (t.notes) html += '<div style="font-size:.67rem;color:var(--muted);margin-bottom:.4rem;font-style:italic">' + esc(t.notes) + '</div>';
    html += '<button class="btn-sm" onclick="togLsEdit(' + i + ')">&#9998; Update</button>';
    html += '<div class="ls-edit" id="lse' + i + '">';
    html += '<div class="fg" style="margin:.4rem 0 .3rem"><div class="fl">State</div><select id="lsSt' + i + '">' + optsHtml + '</select></div>';
    html += '<div class="fg" style="margin-bottom:.3rem"><div class="fl">Technician</div><input type="text" id="lsTc' + i + '" value="' + esc(t.technician_onsite || '') + '" placeholder="Name"></div>';
    html += '<div class="fg" style="margin-bottom:.5rem"><div class="fl">Notes</div><input type="text" id="lsNo' + i + '" value="' + esc(t.notes || '') + '" placeholder="Notes" style="width:100%"></div>';
    html += '<button class="btn-upd" onclick="saveLsStatus(' + i + ')">Save to Lakebase</button>';
    html += '</div></div>';
  }
  document.getElementById('lsGrid').innerHTML = html;
}

function togLsEdit(i) { document.getElementById('lse' + i).classList.toggle('open'); }

function saveLsStatus(i) {
  var t     = lsData[i];
  var state = document.getElementById('lsSt' + i).value;
  var tech  = document.getElementById('lsTc' + i).value;
  var notes = document.getElementById('lsNo' + i).value;
  fetch('/api/live-status/update', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({asset_id: t.asset_id, state: state, technician: tech, notes: notes}),
  })
    .then(function(r) { return r.json(); })
    .then(function(d) {
      if (d.ok) { toast('Saved to Lakebase: ' + t.asset_id); lsOpenState[t.asset_id] = false; loadLiveStatus(true); }
      else toast('Error: ' + (d.error || '?'));
    });
}

setTimeout(initIntro, 80);
loadWO();
setInterval(function() { loadWO(true); }, 30000);
setInterval(function() { if (lsLoaded) loadLiveStatus(true); }, 15000);
</script>
</body>
</html>"""


@app.route("/")
def index():
    html = HTML \
        .replace("__PIPELINE__", IMG_PIPELINE) \
        .replace("__CATALOG__",  IMG_CATALOG) \
        .replace("__WOTABLE__",  IMG_WORK_ORDERS_TABLE) \
        .replace("__MLFLOW__",   IMG_MLFLOW)
    return html
