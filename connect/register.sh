#!/bin/bash
# Run from the project root:  bash connect/register.sh
set -euo pipefail
set -a; . ./.env; set +a
envsubst < connect/connector-aml.json | curl -sS -X POST -H "Content-Type: application/json" --data @- http://localhost:8083/connectors
echo
sleep 5
curl -sS http://localhost:8083/connectors/aml-mysql/status
echo
