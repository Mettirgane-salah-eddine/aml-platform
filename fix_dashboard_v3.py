import json
import requests

BASE = "http://localhost:8088"
s = requests.Session()
r = s.post(f"{BASE}/api/v1/security/login",
           json={"username": "admin", "password": "admin", "provider": "db", "refresh": True})
H = {"Authorization": f"Bearer {r.json()['access_token']}", "Content-Type": "application/json"}
H["X-CSRFToken"] = s.get(f"{BASE}/api/v1/security/csrf_token/", headers=H).json()["result"]
print("login ok")

def put(path, payload):
    r = s.put(f"{BASE}{path}", headers=H, data=json.dumps(payload))
    print("PUT", path, r.status_code, r.text[:120].replace("\n", " "))
    return r

def get(path, params=None):
    return s.get(f"{BASE}{path}", headers=H, params=params)

def post(path, payload):
    r = s.post(f"{BASE}{path}", headers=H, data=json.dumps(payload))
    print("POST", path, r.status_code, r.text[:120].replace("\n", " "))
    return r

CASE_SOURCE = ("CASE source WHEN 'batch' THEN 'Historique (batch)' "
               "WHEN 'stream' THEN 'Temps réel (stream)' ELSE source END")
CASE_PAYS = ("CASE pays_dest WHEN 'MA' THEN 'Maroc' WHEN 'FR' THEN 'France' WHEN 'ES' THEN 'Espagne' "
             "WHEN 'DE' THEN 'Allemagne' WHEN 'IT' THEN 'Italie' WHEN 'GB' THEN 'Royaume-Uni' "
             "WHEN 'US' THEN 'États-Unis' WHEN 'AE' THEN 'Émirats arabes unis' "
             "WHEN 'IR' THEN 'Iran (risque élevé)' WHEN 'KP' THEN 'Corée du Nord (risque élevé)' "
             "WHEN 'MM' THEN 'Myanmar (risque élevé)' ELSE pays_dest END")

# dataset 2: add source column (for the dashboard filter), keep jour + pays labels
put("/api/v1/dataset/2", {"sql": (
    f"SELECT DATE(date_transaction) AS jour, {CASE_PAYS} AS pays_dest, {CASE_SOURCE} AS source, "
    "ROUND(SUM(montant_eur), 2) AS montant_suspect FROM alertes WHERE source = 'batch' GROUP BY 1, 2, 3")})
r = s.put(f"{BASE}/api/v1/dataset/2/refresh", headers=H, data="{}")
print("ds2 refresh:", r.status_code)

# dataset 4 (KPIs): one row per source so the Source filter can scope it
put("/api/v1/dataset/4", {"sql": (
    f"SELECT {CASE_SOURCE} AS source, COUNT(*) AS nb_alertes, "
    "ROUND(SUM(montant_eur), 2) AS montant_total FROM alertes GROUP BY 1")})
r = s.put(f"{BASE}/api/v1/dataset/4/refresh", headers=H, data="{}")
print("ds4 refresh:", r.status_code)

# dataset 5: alert detail (drill-down)
all_ds = get("/api/v1/dataset/", {"q": json.dumps({"page_size": 100})}).json().get("result", [])
items = [d for d in all_ds if d["table_name"] in ("alertes_detail", "Détail des alertes")]
if items:
    ds5 = items[0]["id"]
else:
    r = post("/api/v1/dataset/", {"database": 1, "schema": "aml_serving", "table_name": "alertes_detail",
                                  "sql": (f"SELECT id_transaction, DATE(date_transaction) AS jour, {CASE_SOURCE} AS source, "
                                          f"{CASE_PAYS} AS pays_dest, COALESCE(motif, 'Non renseigné') AS motif, "
                                          "montant_eur, score FROM alertes")})
    ds5 = r.json()["id"]
print("detail dataset id:", ds5)
# the API replaces the whole metric list and rejects names that already exist:
# only push metrics on a fresh dataset (existing ones are kept as-is)
existing = {m["metric_name"] for m in get(f"/api/v1/dataset/{ds5}").json()["result"].get("metrics", [])}
if existing:
    print("ds5 metrics already present, kept:", sorted(existing))
else:
    put(f"/api/v1/dataset/{ds5}", {"metrics": [
        {"metric_name": "montant_eur", "expression": "SUM(montant_eur)"},
        {"metric_name": "score", "expression": "MAX(score)"},
        {"metric_name": "count", "expression": "COUNT(*)"}],
        "cache_timeout": 0})

# chart 6: detail table (create if missing)
r = get("/api/v1/chart/", {"q": json.dumps({"filters": [{"col": "slice_name", "opr": "eq", "value": "Détail des alertes"}]})})
items = r.json().get("result", [])
if items:
    c6 = items[0]["id"]
else:
    params = {"datasource": f"{ds5}__table", "viz_type": "table",
              "groupby": ["id_transaction", "jour", "source", "pays_dest"],
              "metrics": ["montant_eur", "score"], "adhoc_filters": [],
              "page_length": 25, "show_search": True, "table_timestamp_format": "%Y-%m-%d"}
    r = post("/api/v1/chart/", {"slice_name": "Détail des alertes", "viz_type": "table",
                                "datasource_id": ds5, "datasource_type": "table",
                                "params": json.dumps(params)})
    c6 = r.json()["id"]
print("detail chart id:", c6)
uuid6 = get(f"/api/v1/chart/{c6}").json()["result"].get("uuid")

# chart 7: motive distribution (pie, batch only like the other distribution charts)
all_charts = get("/api/v1/chart/", {"q": json.dumps({"page_size": 100})}).json().get("result", [])
items = [ch for ch in all_charts if ch["slice_name"].startswith("Répartition des motifs")]
if items:
    c7 = items[0]["id"]
else:
    params = {"datasource": f"{ds5}__table", "viz_type": "pie",
              "groupby": ["motif"], "metric": "count", "adhoc_filters": [
                  {"clause": "WHERE", "subject": "source", "operator": "==",
                   "comparator": "Historique (batch)", "expressionType": "SIMPLE"}],
              "row_limit": 20, "label_type": "key_value", "show_legend": True,
              "legendOrientation": "top", "donut": False}
    r = post("/api/v1/chart/", {"slice_name": "Répartition des motifs (batch)", "viz_type": "pie",
                                "datasource_id": ds5, "datasource_type": "table",
                                "params": json.dumps(params)})
    c7 = r.json()["id"]
print("motif chart id:", c7)
uuid7 = get(f"/api/v1/chart/{c7}").json()["result"].get("uuid")

# dashboard: add detail row, extend markdown, add Source native filter
res = get("/api/v1/dashboard/1").json()["result"]
metadata = json.loads(res.get("json_metadata") or "{}")
# json_metadata.positions is the authoritative layout (position_json can lag
# behind on a fresh instance: it only lists the rows created at dashboard creation)
positions = metadata.get("positions") or json.loads(res["position_json"])
for row, child in (("ROW-MD", "MARKDOWN-1"), ("ROW-KPI", None)):
    if row not in positions:
        positions[row] = {"id": row, "type": "ROW", "meta": {}, "children": ([child] if child else []),
                          "parents": ["ROOT_ID", "GRID_ID"]}
if "MARKDOWN-1" not in positions:
    positions["MARKDOWN-1"] = {"id": "MARKDOWN-1", "type": "MARKDOWN",
                               "meta": {"code": "", "height": 34, "width": 12},
                               "parents": ["ROOT_ID", "GRID_ID", "ROW-MD"]}
positions["ROW-DETAIL"] = {"id": "ROW-DETAIL", "type": "ROW", "meta": {}, "children": [f"CHART-{c6}"],
                           "parents": ["ROOT_ID", "GRID_ID"]}
positions[f"CHART-{c6}"] = {"id": f"CHART-{c6}", "type": "CHART",
                            "meta": {"chartId": c6, "sliceName": "Détail des alertes", "width": 12,
                                     "height": 90, "uuid": uuid6},
                            "parents": ["ROOT_ID", "GRID_ID", "ROW-DETAIL"]}
positions["ROW-MOTIF"] = {"id": "ROW-MOTIF", "type": "ROW", "meta": {}, "children": [f"CHART-{c7}"],
                          "parents": ["ROOT_ID", "GRID_ID"]}
positions[f"CHART-{c7}"] = {"id": f"CHART-{c7}", "type": "CHART",
                            "meta": {"chartId": c7, "sliceName": "Répartition des motifs", "width": 12,
                                     "height": 45, "uuid": uuid7},
                            "parents": ["ROOT_ID", "GRID_ID", "ROW-MOTIF"]}
grid_children = positions["GRID_ID"]["children"]
if "ROW-MOTIF" not in grid_children:
    idx = grid_children.index("ROW-DETAIL") if "ROW-DETAIL" in grid_children else len(grid_children)
    grid_children.insert(idx, "ROW-MOTIF")
if "ROW-DETAIL" not in grid_children:
    grid_children.append("ROW-DETAIL")
md = positions.get("MARKDOWN-1", {}).get("meta", {}).get("code", "")
if "Le tableau « Détail des alertes » liste" not in md:
    md += ("\n\nLe tableau « Détail des alertes » liste chaque transaction signalée (montant, pays, score), "
           "trié par montant décroissant.")
    positions["MARKDOWN-1"]["meta"]["code"] = md
metadata["positions"] = positions
# NOTE: no native filter on purpose — Superset 6.1 crashes or ignores
# API-created native filters (select plugin unregistered / scope format).
# Add one manually in the UI (Edit dashboard) if wanted.
put("/api/v1/dashboard/1", {"json_metadata": json.dumps(metadata), "position_json": json.dumps(positions)})

res = get("/api/v1/dashboard/1").json()["result"]
print("dashboard charts now:", res.get("charts"))
