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
    print("PUT", path, r.status_code, r.text[:140].replace("\n", " "))
    return r

def get(path, params=None):
    return s.get(f"{BASE}{path}", headers=H, params=params)

def post(path, payload):
    r = s.post(f"{BASE}{path}", headers=H, data=json.dumps(payload))
    print("POST", path, r.status_code, r.text[:140].replace("\n", " "))
    return r

# 1) readable labels in datasets 1 and 2, Top-10 limit in dataset 3
put("/api/v1/dataset/1", {"sql": (
    "SELECT DATE(date_transaction) AS jour, "
    "CASE source WHEN 'batch' THEN 'Historique (batch)' WHEN 'stream' THEN 'Temps réel (stream)' "
    "ELSE source END AS source, COUNT(*) AS nb_alertes FROM alertes WHERE source = 'batch' GROUP BY 1, 2")})
put("/api/v1/dataset/2", {"sql": (
    "SELECT DATE(date_transaction) AS jour, "
    "CASE WHEN pays_dest = 'MA' THEN 'Maroc' WHEN pays_dest = 'FR' THEN 'France' "
    "WHEN pays_dest = 'DE' THEN 'Allemagne' WHEN pays_dest = 'ES' THEN 'Espagne' "
    "WHEN pays_dest = 'IR' THEN 'Iran (risque élevé)' WHEN pays_dest = 'KP' THEN 'Corée du Nord (risque élevé)' "
    "WHEN pays_dest = 'US' THEN 'États-Unis' WHEN pays_dest = 'IT' THEN 'Italie' "
    "ELSE 'Autres pays' END AS pays_dest, "
    "CASE source WHEN 'batch' THEN 'Historique (batch)' WHEN 'stream' THEN 'Temps réel (stream)' "
    "ELSE source END AS source, "
    "ROUND(SUM(montant_eur), 2) AS montant_suspect FROM alertes WHERE source = 'batch' GROUP BY 1, 2, 3")})
# refresh metadata so the new temporal column (jour) is registered and becomes main_dttm_col
r = s.put(f"{BASE}/api/v1/dataset/2/refresh", headers=H, data="{}")
print("dataset2 refresh:", r.status_code)
put("/api/v1/dataset/3", {"sql": (
    "SELECT LEFT(client_hash, 12) AS client, nb_alertes, montant_suspect, score_max "
    "FROM risque_client ORDER BY montant_suspect DESC LIMIT 10")})

# 2) KPI dataset (create if missing) + its metrics
all_ds = get("/api/v1/dataset/", {"q": json.dumps({"page_size": 100})}).json().get("result", [])
items = [d for d in all_ds if d["table_name"] in ("total_alertes", "Total alertes")]
if items:
    ds4 = items[0]["id"]
else:
    r = post("/api/v1/dataset/", {"database": 1, "schema": "aml_serving", "table_name": "total_alertes",
                                  "sql": "SELECT COUNT(*) AS nb_alertes, ROUND(SUM(montant_eur), 2) AS montant_total FROM alertes"})
    ds4 = r.json()["id"]
print("kpi dataset id:", ds4)
existing = {m["metric_name"] for m in get(f"/api/v1/dataset/{ds4}").json()["result"].get("metrics", [])}
if existing:
    print("kpi metrics already present, kept:", sorted(existing))
else:
    put(f"/api/v1/dataset/{ds4}", {"metrics": [
        {"metric_name": "nb_alertes", "expression": "SUM(nb_alertes)"},
        {"metric_name": "montant_total", "expression": "SUM(montant_total)"}]})

# 3) no caching on the dashboard datasets (KPIs must track the live stream)
for ds in (1, 2, 3, ds4):
    put(f"/api/v1/dataset/{ds}", {"cache_timeout": 0})

# 4) chart fixes: monthly stacked bar (Superset 6 bars need a temporal column),
#    rename table chart (its SQL already limits to Top 10; no row_limit param)
for cid, mutate in [
    (2, lambda p: (p.update({"viz_type": "echarts_timeseries_bar", "granularity_sqla": "jour",
                             "time_grain_sqla": "P1M", "stackedStyle": "stack",
                             "x_axis_label": "Mois", "y_axis_label": "Montant suspect (EUR)"}),
                   p.pop("sort_by_metric", None))),
    (3, lambda p: (p.update({"metrics": ["montant_suspect", "nb_alertes", "score_max"],
                             "sort_by_metric": True}),
                   p.pop("row_limit", None))),
]:
    res = get(f"/api/v1/chart/{cid}").json()["result"]
    params = json.loads(res["params"])
    mutate(params)
    put(f"/api/v1/chart/{cid}", {"params": json.dumps(params)})
put("/api/v1/chart/2", {"slice_name": "Montant suspect par mois et par pays"})
put("/api/v1/chart/3", {"slice_name": "Top 10 clients à risque (pseudonymisés)"})

# 4) KPI charts (create if missing)
def ensure_chart(title, viz, ds_id, params):
    r = get("/api/v1/chart/", {"q": json.dumps({"filters": [{"col": "slice_name", "opr": "eq", "value": title}]})})
    items = r.json().get("result", [])
    if items:
        return items[0]["id"]
    r = post("/api/v1/chart/", {"slice_name": title, "viz_type": viz, "datasource_id": ds_id,
                                "datasource_type": "table", "params": json.dumps(params)})
    return r.json()["id"]

c4 = ensure_chart("Total alertes", "big_number_total", ds4,
                  {"datasource": f"{ds4}__table", "viz_type": "big_number_total", "metric": "nb_alertes",
                   "header_text": "Total alertes", "subheader": "toutes sources"})
c5 = ensure_chart("Montant suspect total", "big_number_total", ds4,
                  {"datasource": f"{ds4}__table", "viz_type": "big_number_total", "metric": "montant_total",
                   "header_text": "Montant suspect total", "subheader": "EUR, toutes sources"})
print("kpi charts:", c4, c5)

# 5) dashboard layout: markdown header + KPI row + existing rows at full width
res = get("/api/v1/dashboard/1").json()["result"]
positions = json.loads(res["position_json"])
metadata = json.loads(res.get("json_metadata") or "{}")
uuids = {}
for cid in (1, 2, 3, c4, c5):
    cdata = get(f"/api/v1/chart/{cid}").json()["result"]
    uuids[cid] = cdata.get("uuid")

md_text = ("# Détection du blanchiment — vue décisionnelle\n\n"
           "**Alertes** du modèle GBT (seuil 0,95 : précision 91 %, rappel 68 %). **Historique (batch)** = 12 mois "
           "retraités chaque nuit par Airflow · **Temps réel (stream)** = scoring en continu via Kafka/Debezium. "
           "Identifiants clients pseudonymisés (RGPD).\n\n"
           "Le tableau « Détail des alertes » liste chaque transaction signalée (montant, pays, score), "
           "trié par montant décroissant ; le camembert « Répartition des motifs » montre le motif dominant de chaque alerte.\n\n"
           "Les graphiques journalier et mensuel ne montrent que l'historique (batch), pour des périodes "
           "comparables ; le stream temps réel est dans les KPI, le détail et Grafana. L'horodatage en haut "
           "de page indique la dernière modification du dashboard, pas des données.")
positions["ROW-MD"] = {"id": "ROW-MD", "type": "ROW", "meta": {}, "children": ["MARKDOWN-1"],
                       "parents": ["ROOT_ID", "GRID_ID"]}
positions["MARKDOWN-1"] = {"id": "MARKDOWN-1", "type": "MARKDOWN",
                           "meta": {"code": md_text, "height": 34, "width": 12},
                           "parents": ["ROOT_ID", "GRID_ID", "ROW-MD"]}
positions["ROW-KPI"] = {"id": "ROW-KPI", "type": "ROW", "meta": {}, "children": [f"CHART-{c4}", f"CHART-{c5}"],
                        "parents": ["ROOT_ID", "GRID_ID"]}
for cid, title in [(c4, "Total alertes"), (c5, "Montant suspect total")]:
    positions[f"CHART-{cid}"] = {"id": f"CHART-{cid}", "type": "CHART",
                                 "meta": {"chartId": cid, "sliceName": title, "width": 6, "height": 21,
                                          "uuid": uuids.get(cid)},
                                 "parents": ["ROOT_ID", "GRID_ID", "ROW-KPI"]}
for cid in (1, 2, 3):
    node = positions.get(f"CHART-{cid}")
    if node:
        node["meta"]["width"] = 12
        if cid == 3:
            node["meta"]["sliceName"] = "Top 10 clients à risque (pseudonymisés)"
            node["meta"]["height"] = 65
head = ["ROW-MD", "ROW-KPI", "ROW-1", "ROW-2", "ROW-3"]
rest = [r for r in positions["GRID_ID"]["children"] if r not in head]
positions["GRID_ID"]["children"] = head + rest   # keeps ROW-MOTIF / ROW-DETAIL if already addedmetadata["positions"] = positions
put("/api/v1/dashboard/1", {"json_metadata": json.dumps(metadata)})

res = get("/api/v1/dashboard/1").json()["result"]
print("dashboard charts now:", res.get("charts"))
