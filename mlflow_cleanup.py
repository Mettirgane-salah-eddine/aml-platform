import requests

BASE = "http://mlflow:5000"
s = requests.Session()

r = s.post(f"{BASE}/api/2.0/mlflow/runs/search",
           json={"experiment_ids": ["1"], "max_results": 100})
runs = r.json().get("runs", [])
print("runs before:", len(runs))
by_name = {}
for run in runs:
    name = run["data"]["tags"][0]["value"] if False else None
    tags = {t["key"]: t["value"] for t in run["data"].get("tags", [])}
    name = tags.get("mlflow.runName") or run["info"].get("run_name")
    by_name.setdefault(name, []).append(run)

deleted = 0
for name, lst in by_name.items():
    lst_sorted = sorted(lst, key=lambda x: x["info"]["start_time"], reverse=True)
    keep = lst_sorted[0]
    print(f"{name}: keeping {keep['info']['run_id'][:8]} (start {keep['info']['start_time']}), deleting {len(lst_sorted)-1}")
    for old in lst_sorted[1:]:
        rr = s.post(f"{BASE}/api/2.0/mlflow/runs/delete", json={"run_id": old["info"]["run_id"]})
        print("  delete", old["info"]["run_id"][:8], rr.status_code)
        deleted += rr.status_code < 300

r = s.post(f"{BASE}/api/2.0/mlflow/experiments/delete", json={"experiment_id": "0"})
print("delete Default experiment:", r.status_code, r.text[:120])

r = s.post(f"{BASE}/api/2.0/mlflow/runs/search",
           json={"experiment_ids": ["1"], "max_results": 100})
print("runs after:", len(r.json().get("runs", [])), "deleted:", deleted)
