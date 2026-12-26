# Full health check. Run from the project root:  powershell -ExecutionPolicy Bypass -File verify_all.ps1
$dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
$docker = if ($dockerCmd) { $dockerCmd.Source } else { "C:\Program Files\Docker\Docker\resources\bin\docker.exe" }
Set-Location $PSScriptRoot

Write-Output "=== SERVICES ==="
& $docker compose --profile pipeline --profile live --profile bi --profile monitoring ps

# read ANALYST_PASSWORD from .env (same parsing as register.ps1)
$analystPw = "analyste"
if (Test-Path .env) {
    Get-Content .env | Where-Object { $_ -match '^\s*ANALYST_PASSWORD=' } | ForEach-Object {
        $analystPw = ($_ -split '=', 2)[1].Trim()
    }
}

Write-Output "`n=== WEB UIs ==="
foreach ($p in @(@("Airflow",8080), @("MLflow",5000), @("Superset",8088), @("Grafana",3000), @("Debezium",8083))) {
    # curl.exe handles 302 login redirects correctly (200/302 = up, 000 = down)
    $code = & curl.exe -s -o NUL -w "%{http_code}" --max-time 5 "http://localhost:$($p[1])/"
    if (-not $code) { $code = "unreachable" }
    Write-Output "$($p[0]) (port $($p[1])): HTTP $code"
}

Write-Output "`n=== SERVING DATABASE ==="
Get-Content scripts\verify.sql | & $docker exec -i aml-mysql-1 mysql -uanalyste "-p$analystPw" aml_serving

Write-Output "`n=== MLFLOW EXPERIMENTS ==="
try {
    $body = '{"max_results":5}'
    $exp = Invoke-RestMethod -Uri "http://localhost:5000/api/2.0/mlflow/experiments/search" -Method Post -ContentType "application/json" -Body $body
    $exp.experiments | Select-Object name, experiment_id | Format-Table -AutoSize
} catch { Write-Output "MLflow API error: $($_.Exception.Message)" }

Write-Output "`n=== DATA FRESHNESS (historique vs aujourdhui) ==="
try {
    $lastLine = Get-Content "data\historique_transactions.csv" -Tail 1
    $lastDate = [datetime]::ParseExact($lastLine.Split(",")[1].Trim(), "yyyy-MM-dd HH:mm:ss", $null)
    $ageDays = [int]((Get-Date).ToUniversalTime() - $lastDate).TotalDays
    $lastDateStr = $lastDate.ToString("yyyy-MM-dd")
    Write-Output "historique_transactions.csv : derniere transaction le $lastDateStr (age ${ageDays} j)"
    if ($ageDays -gt 25) {
        Write-Output "ATTENTION : donnees de plus de 25 jours - les features live (fenetre 31 j) degradent les alertes stream."
        Write-Output "Regenerer : python3 generator/generate_history.py --rows 50000 --end-date DATE_DU_JOUR (voir README)"
    }
} catch { Write-Output "Data freshness check failed: $($_.Exception.Message)" }

Write-Output "`n=== STREAM LOG ==="
& $docker compose logs stream --tail 8
