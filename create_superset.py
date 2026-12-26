"""Create Superset database + virtual datasets + charts + dashboard via REST API.
Run inside the superset container:
  docker compose exec -T superset python /tmp/create_superset.py
"""
import json
import os
import sys

import requests

BASE = "http://localhost:8088"
ADMIN = ("admin", "admin")

s = requests.Session()

def login():
    r = s.post(f"{BASE}/api/v1/security/login",
               json={"username": ADMIN[0], "password": ADMIN[1], "provider": "db", "refresh": True})
    r.raise_for_status()
    return r.json()["access_token"]

TOKEN = login()
H = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
_r = s.get(f"{BASE}/api/v1/security/csrf_token/", headers=H)
print("csrf status:", _r.status_code)
H["X-CSRFToken"] = _r.json()["result"]
print("logged in")

def get(path, params=None):
    r = s.get(f"{BASE}{path}", headers=H, params=params)
    print("GET", path, r.status_code)
    return r

def post(path, payload):
    r = s.post(f"{BASE}{path}", headers=H, data=json.dumps(payload))
    print("POST", path, r.status_code, r.text[:300])
    return r

# --- database ---
r = get("/api/v1/database/", {"q": json.dumps({"filters": [{"col": "database_name", "opr": "eq", "value": "AML Serving"}]})})
db_id = None
try:
    items = r.json().get("result", [])
    if items:
        db_id = items[0]["id"]
except Exception as e:
    print("db list parse:", e)

if not db_id:
    r = post("/api/v1/database/", {
        "database_name": "AML Serving",
        "sqlalchemy_uri": f"mysql+pymysql://analyste:{os.environ.get('ANALYST_PASSWORD', 'analyste')}@mysql:3306/aml_serving",
        "allow_csv_upload": False,
    })
    r.raise_for_status()
    db_id = r.json()["id"]
print("database id:", db_id)

DATASETS = [
    # Daily/monthly charts are batch-only on purpose (comparable full periods;
    # the stream lives in KPI/detail/Grafana) — same SQL as the live instance.
    ("alertes_par_jour",
     "SELECT DATE(date_transaction) AS jour, "
     "CASE source WHEN 'batch' THEN 'Historique (batch)' WHEN 'stream' THEN 'Temps réel (stream)' "
     "ELSE source END AS source, COUNT(*) AS nb_alertes FROM alertes WHERE source = 'batch' GROUP BY 1, 2"),
    ("montant_suspect_par_pays",
     "SELECT DATE(date_transaction) AS jour, "
     "CASE pays_dest WHEN 'MA' THEN 'Maroc' WHEN 'FR' THEN 'France' WHEN 'ES' THEN 'Espagne' "
     "WHEN 'DE' THEN 'Allemagne' WHEN 'IT' THEN 'Italie' WHEN 'GB' THEN 'Royaume-Uni' "
     "WHEN 'US' THEN 'États-Unis' WHEN 'AE' THEN 'Émirats arabes unis' "
     "WHEN 'IR' THEN 'Iran (risque élevé)' WHEN 'KP' THEN 'Corée du Nord (risque élevé)' "
     "WHEN 'MM' THEN 'Myanmar (risque élevé)' ELSE pays_dest END AS pays_dest, "
     "ROUND(SUM(montant_eur), 2) AS montant_suspect FROM alertes WHERE source = 'batch' GROUP BY 1, 2"),
    ("top_clients_risque",
     "SELECT LEFT(client_hash, 12) AS client, nb_alertes, montant_suspect, score_max FROM risque_client"),
]

ds_ids = {}
for name, sql in DATASETS:
    r = get("/api/v1/dataset/", {"q": json.dumps({"filters": [{"col": "table_name", "opr": "eq", "value": name}]})})
    found = None
    try:
        items = r.json().get("result", [])
        if items:
            found = items[0]["id"]
    except Exception:
        pass
    if found:
        ds_ids[name] = found
        print(name, "exists", found)
        continue
    r = post("/api/v1/dataset/", {
        "database": db_id,
        "schema": "aml_serving",
        "table_name": name,
        "sql": sql,
    })
    if r.status_code >= 400:
        print("dataset create failed, trying database_id key")
        r = post("/api/v1/dataset/", {
            "database_id": db_id,
            "schema": "aml_serving",
            "table_name": name,
            "sql": sql,
        })
    r.raise_for_status()
    ds_ids[name] = r.json()["id"]
    print(name, "created", ds_ids[name])

# --- dataset metrics (virtual-dataset columns are not metrics by default) ---
METRICS = {
    "alertes_par_jour": [("nb_alertes", "SUM(nb_alertes)")],
    "montant_suspect_par_pays": [("montant_suspect", "SUM(montant_suspect)")],
    "top_clients_risque": [("nb_alertes", "SUM(nb_alertes)"),
                           ("montant_suspect", "SUM(montant_suspect)"),
                           ("score_max", "MAX(score_max)")],
}
for dsname, mets in METRICS.items():
    payload = {"metrics": [{"metric_name": n, "expression": e} for n, e in mets]}
    r = s.put(f"{BASE}/api/v1/dataset/{ds_ids[dsname]}", headers=H, data=json.dumps(payload))
    print(f"dataset {dsname} metrics: {r.status_code}")

# --- charts ---
CHARTS = [
    ("Alertes par jour", "echarts_timeseries_line", "alertes_par_jour",
     {"datasource": f"{ds_ids['alertes_par_jour']}__table", "viz_type": "echarts_timeseries_line",
      "groupby": ["source"], "metrics": ["nb_alertes"], "granularity_sqla": "jour",
      "time_grain_sqla": "P1D", "x_axis_label": "Jour", "y_axis_label": "Alertes"}),
    ("Montant suspect par mois et par pays", "echarts_timeseries_bar", "montant_suspect_par_pays",
     {"datasource": f"{ds_ids['montant_suspect_par_pays']}__table", "viz_type": "echarts_timeseries_bar",
      "granularity_sqla": "jour", "time_grain_sqla": "P1M", "stackedStyle": "stack",
      "groupby": ["pays_dest"], "metrics": ["montant_suspect"], "x_axis_label": "Mois", "y_axis_label": "Montant suspect (EUR)"}),
    ("Top 10 clients à risque (pseudonymisés)", "table", "top_clients_risque",
     {"datasource": f"{ds_ids['top_clients_risque']}__table", "viz_type": "table",
      "metrics": ["montant_suspect", "nb_alertes", "score_max"], "groupby": ["client"],
      "sort_by_metric": True}),
]

chart_ids = {}
for title, viz, dsname, params in CHARTS:
    r = get("/api/v1/chart/", {"q": json.dumps({"filters": [{"col": "slice_name", "opr": "eq", "value": title}]})})
    found = None
    try:
        items = r.json().get("result", [])
        if items:
            found = items[0]["id"]
    except Exception:
        pass
    if found:
        chart_ids[title] = found
        print(title, "exists", found)
        continue
    payload = {
        "slice_name": title,
        "viz_type": viz,
        "datasource_id": ds_ids[dsname],
        "datasource_type": "table",
        "params": json.dumps(params),
    }
    r = post("/api/v1/chart/", payload)
    r.raise_for_status()
    chart_ids[title] = r.json()["id"]
    print(title, "created", chart_ids[title])

# --- dashboard ---
position = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
            "GRID_ID": {"id": "GRID_ID", "type": "GRID", "meta": {"0": 0}, "children": []}}
meta = {"default_filters": "{}", "expanded_slices": {}, "refresh_frequency": 0, "timed_refresh_immune_slices": [], "color_scheme": None}
children = []
for i, (title, _, _, _) in enumerate(CHARTS, start=1):
    cid = chart_ids[title]
    row = f"ROW-{i}"
    position[row] = {"id": row, "type": "ROW", "meta": {"0": 0}, "children": [f"CHART-{cid}"]}
    position[f"CHART-{cid}"] = {"meta": {"height": 50, "width": 8, "chartId": cid, "sliceName": title},
                                "id": f"CHART-{cid}", "type": "CHART", "parents": ["ROOT_ID", "GRID_ID", row]}
    position["GRID_ID"]["children"].append(row)

r = get("/api/v1/dashboard/", {"q": json.dumps({"filters": [{"col": "dashboard_title", "opr": "eq", "value": "AML - décisionnel"}]})})
exists = False
try:
    exists = bool(r.json().get("result"))
except Exception:
    pass
if not exists:
    r = post("/api/v1/dashboard/", {
        "dashboard_title": "AML - décisionnel",
        "slug": "aml-decisionnel",
        "position_json": json.dumps(position),
        # "positions" inside json_metadata is what makes Superset attach the
        # charts (meta.chartId + uuid) to the dashboard; without it the
        # frontend shows "no chart definition associated with this component".
        "json_metadata": json.dumps({**meta, "positions": position}),
        "published": True,
    })
    print("dashboard:", r.status_code, r.text[:300])
else:
    print("dashboard already exists")

print("DONE", json.dumps(chart_ids))
