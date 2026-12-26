import json
import requests

BASE = "http://localhost:8088"
s = requests.Session()
r = s.post(f"{BASE}/api/v1/security/login",
           json={"username": "admin", "password": "admin", "provider": "db", "refresh": True})
H = {"Authorization": f"Bearer {r.json()['access_token']}", "Content-Type": "application/json"}
H["X-CSRFToken"] = s.get(f"{BASE}/api/v1/security/csrf_token/", headers=H).json()["result"]

WANTED = {
    1: [("nb_alertes", "SUM(nb_alertes)"), ("count", "COUNT(*)")],
    2: [("montant_suspect", "SUM(montant_suspect)"), ("count", "COUNT(*)")],
    4: [("nb_alertes", "SUM(nb_alertes)"), ("montant_total", "SUM(montant_total)"), ("count", "COUNT(*)")],
    5: [("montant_eur", "SUM(montant_eur)"), ("score", "MAX(score)"), ("count", "COUNT(*)")],
}
# Superset 6.1 PUT metrics semantics: the payload REPLACES the dataset's whole
# metric list, but rejects names that already exist — unless the existing
# metric is sent back with its id. So: send the full desired list, keeping
# ids for metrics that already exist. Idempotent.
for ds, wanted in WANTED.items():
    res = s.get(f"{BASE}/api/v1/dataset/{ds}", headers=H).json()["result"]
    by_name = {m["metric_name"]: m for m in res.get("metrics", [])}
    payload_metrics = []
    for name, expr in wanted:
        entry = {"metric_name": name, "expression": expr}
        if name in by_name and by_name[name].get("id") is not None:
            entry["id"] = by_name[name]["id"]
        payload_metrics.append(entry)
    r = s.put(f"{BASE}/api/v1/dataset/{ds}", headers=H, data=json.dumps({"metrics": payload_metrics}))
    res = s.get(f"{BASE}/api/v1/dataset/{ds}", headers=H).json()["result"]
    print(f"ds{ds} PUT={r.status_code} metrics now:", sorted(m["metric_name"] for m in res.get("metrics", [])))
