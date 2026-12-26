# Register the Debezium connector from PowerShell (Docker Desktop engine).
# Run from the project root:  powershell -File connect\register.ps1
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot\..


# load .env into a hashtable
$envVars = @{}
Get-Content .env | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    $envVars[$k.Trim()] = $v.Trim()
}

$json = Get-Content connect\connector-aml.json -Raw
foreach ($k in $envVars.Keys) { $json = $json.Replace('${' + $k + '}', $envVars[$k]) }

$headers = @{ "Content-Type" = "application/json" }
# retry the POST itself: Connect may not be listening yet right after `docker compose up`
for ($i = 1; $i -le 12; $i++) {
    try {
        $resp = Invoke-RestMethod -Uri "http://localhost:8083/connectors" -Method Post -Headers $headers -Body $json -TimeoutSec 15
        Write-Output "Connector created: $($resp.name)"
        break
    } catch {
        if ($_.Exception.Message -match "already exists" -or $_.ErrorDetails.Message -match "already exists") {
            Write-Output "Connector already exists, continuing"
            break
        }
        Write-Output "attempt $i: POST failed ($($_.Exception.Message)), retrying in 5s..."
        Start-Sleep -Seconds 5
        if ($i -eq 12) { throw }
    }
}
# wait for Connect to be ready (startup race right after `docker compose up`)
for ($i = 1; $i -le 12; $i++) {
    try {
        $status = Invoke-RestMethod -Uri "http://localhost:8083/connectors/aml-mysql/status" -TimeoutSec 10
        $status | ConvertTo-Json -Depth 6
        break
    } catch {
        Write-Output "attempt $i: Connect not ready yet, retrying in 5s..."
        Start-Sleep -Seconds 5
        if ($i -eq 12) { throw }
    }
}
