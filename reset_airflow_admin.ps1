# Reset the Airflow admin password to admin/admin.
# Needed after recreating the airflow container (its password file is regenerated randomly,
# and the DAG comes back paused). Run from the project root:
#   powershell -ExecutionPolicy Bypass -File reset_airflow_admin.ps1
$dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
$docker = if ($dockerCmd) { $dockerCmd.Source } else { "C:\Program Files\Docker\Docker\resources\bin\docker.exe" }
Set-Location $PSScriptRoot

$py = @'
import json
path = "/opt/airflow/simple_auth_manager_passwords.json.generated"
with open(path, "w") as f:
    json.dump({"admin": "admin"}, f)
print("password file set to admin/admin")
'@
Set-Content -Path "$env:TEMP\set_airflow_pw.py" -Value $py -Encoding UTF8
& $docker cp "$env:TEMP\set_airflow_pw.py" aml-airflow-1:/tmp/set_airflow_pw.py
& $docker exec aml-airflow-1 python /tmp/set_airflow_pw.py
& $docker compose restart airflow 2>&1 | Select-Object -Last 1
# readiness poll instead of a fixed sleep (first-boot migrations can exceed 40s)
$code = "000"
for ($i = 1; $i -le 24; $i++) {
    $code = & curl.exe -s -o NUL -w "%{http_code}" --max-time 10 -d "username=admin&password=admin" http://localhost:8080/auth/token
    if ($code -eq "201") { break }
    Write-Output "attempt ${i}: Airflow not ready (HTTP $code), retrying in 10s..."
    Start-Sleep -Seconds 10
}
if ($code -ne "201") { throw "Airflow token login never returned 201 (last HTTP $code) - check 'docker compose logs airflow'" }
Write-Output "Airflow token login admin/admin: HTTP $code (201 = OK)"
# the DAG comes back paused after a container recreate: unpause it
& $docker exec aml-airflow-1 airflow dags unpause aml_pipeline
Write-Output "DAG aml_pipeline unpaused"
