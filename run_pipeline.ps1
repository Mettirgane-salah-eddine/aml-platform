# Run the 5 batch jobs directly inside the airflow container (same commands as the DAG).
# Run from the project root:  powershell -ExecutionPolicy Bypass -File run_pipeline.ps1
$dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
$docker = if ($dockerCmd) { $dockerCmd.Source } else { "C:\Program Files\Docker\Docker\resources\bin\docker.exe" }
Set-Location $PSScriptRoot
$cmd = "cd /opt/project/jobs && " + (($args | ForEach-Object { "PYTHONDONTWRITEBYTECODE=1 /opt/jobs-venv/bin/python $_ " }) -join "&& ")
if ($args.Count -eq 0) {
    $cmd = "cd /opt/project/jobs && PYTHONDONTWRITEBYTECODE=1 /opt/jobs-venv/bin/python bronze_batch.py && PYTHONDONTWRITEBYTECODE=1 /opt/jobs-venv/bin/python silver.py && PYTHONDONTWRITEBYTECODE=1 /opt/jobs-venv/bin/python gold.py && PYTHONDONTWRITEBYTECODE=1 /opt/jobs-venv/bin/python train.py && PYTHONDONTWRITEBYTECODE=1 /opt/jobs-venv/bin/python retention.py"
}
Write-Output "Running: $cmd"
& $docker compose exec -T airflow bash -c $cmd
