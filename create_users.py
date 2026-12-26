"""Create the read-only demo analyst account (idempotent).

- Superset: user `analyste` (password `analyste`) with role `AnalysteRO`
  (custom clone of Alpha without write/manage permissions — created by
  scripts/make_ro_role.py inside the superset container; falls back to
  Alpha with a warning if that role does not exist yet).
- Grafana: user `analyste` (password `analyste`) with Viewer role in Main Org
  (view dashboards, no editing).
Admin accounts (admin/admin) stay for exploitation; MySQL already has the
read-only `analyste` account used by both tools as datasource.

Run from the host (stdlib only):
    python3 create_users.py
Overrides: SUPERSET_URL / GRAFANA_URL (e.g. http://host.docker.internal:3000 in a container).
"""
import base64
import json
import os
import urllib.error
import urllib.request

SUPERSET = os.environ.get("SUPERSET_URL", "http://localhost:8088")
GRAFANA = os.environ.get("GRAFANA_URL", "http://localhost:3000")
ANALYST = {"username": "analyste", "password": "analyste"}


def req(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method,
                               headers=headers or {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            return e.code, json.loads(raw or "{}")
        except json.JSONDecodeError:
            return e.code, {"raw": raw[:300]}


# --- Superset ---
s, tok = req("POST", f"{SUPERSET}/api/v1/security/login",
             {"username": "admin", "password": "admin", "provider": "db", "refresh": True})
H = {"Authorization": f"Bearer {tok['access_token']}", "Content-Type": "application/json"}
s, users = req("GET", f"{SUPERSET}/api/v1/security/users/", headers=H)
s, roles = req("GET", f"{SUPERSET}/api/v1/security/roles/", headers=H)
role_ids = {r["name"]: r["id"] for r in roles.get("result", [])}
if "AnalysteRO" not in role_ids:
    raise SystemExit("AnalysteRO role missing - run scripts/make_ro_role.py in the superset container first")
preferred = "AnalysteRO"
mine = next((u for u in users.get("result", []) if u["username"] == "analyste"), None)
if mine is not None:
    have = [r["name"] for r in mine.get("roles", [])]
    if preferred not in have:
        payload = {"first_name": mine["first_name"], "last_name": mine["last_name"],
                   "username": "analyste", "email": mine["email"], "roles": [role_ids[preferred]]}
        s, r = req("PUT", f"{SUPERSET}/api/v1/security/users/{mine['id']}", payload, H)
        print(f"Superset analyste role {have} -> {preferred}:", s)
    else:
        print("Superset: analyste already exists with", preferred)
else:
    payload = {"first_name": "Analyste", "last_name": "AML",
               "username": "analyste", "email": "analyste@aml.local",
               "password": "analyste", "roles": [role_ids[preferred]]}
    s, r = req("POST", f"{SUPERSET}/api/v1/security/users/", payload, H)
    print("Superset create analyste:", s, str(r)[:200])
s, tok2 = req("POST", f"{SUPERSET}/api/v1/security/login",
              {**ANALYST, "provider": "db", "refresh": True})
print("Superset analyste login:", s, "OK" if s == 200 else tok2)

# --- Grafana ---
GH = {"Authorization": "Basic " + base64.b64encode(b"admin:admin").decode(),
      "Content-Type": "application/json"}
s, gusers = req("GET", f"{GRAFANA}/api/users", headers=GH)
logins = [u["login"] for u in gusers] if isinstance(gusers, list) else []
if "analyste" in logins:
    print("Grafana: analyste already exists")
else:
    s, r = req("POST", f"{GRAFANA}/api/admin/users",
               {"name": "Analyste", "email": "analyste@aml.local",
                "login": "analyste", "password": "analyste"}, GH)
    print("Grafana create analyste:", s, str(r)[:200])
s, orgusers = req("GET", f"{GRAFANA}/api/orgs/1/users", headers=GH)
mine = [u for u in orgusers if u["login"] == "analyste"] if isinstance(orgusers, list) else []
if not mine:
    s, r = req("POST", f"{GRAFANA}/api/orgs/1/users",
               {"loginOrEmail": "analyste", "role": "Viewer"}, GH)
    print("Grafana org membership:", s, str(r)[:200])
elif mine[0].get("role") != "Viewer":
    s, r = req("PUT", f"{GRAFANA}/api/orgs/1/users/{mine[0]['userId']}",
               {"role": "Viewer"}, GH)
    print("Grafana org role set Viewer:", s, str(r)[:200])
else:
    print("Grafana: analyste already Viewer")
AH = {"Authorization": "Basic " + base64.b64encode(b"analyste:analyste").decode()}
s, me = req("GET", f"{GRAFANA}/api/user", headers=AH)
print("Grafana analyste login:", s, me.get("login") if isinstance(me, dict) else me)
