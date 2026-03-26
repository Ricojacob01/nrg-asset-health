#!/usr/bin/env bash
# Deploy script for Databricks App
# Usage: APP_NAME=nrg-asset-health WORKSPACE_EMAIL=rico.martinez@databricks.com ./scripts/deploy.sh
#
# Required env vars:
#   APP_NAME          - Databricks app name (e.g., "nrg-asset-health")
#   WORKSPACE_EMAIL   - Your Databricks workspace email
#
# Optional env vars:
#   DATABRICKS_PROFILE - CLI profile (default: latam-hunter)

set -euo pipefail

APP_NAME="${APP_NAME:-nrg-asset-health}"
WORKSPACE_EMAIL="${WORKSPACE_EMAIL:-rico.martinez@databricks.com}"
PROFILE="${DATABRICKS_PROFILE:-fe-vm-ardemo-classic-dnubtw}"

echo "=== Building frontend ==="
cd frontend && npm run build && cd ..

echo "=== Syncing to workspace ==="
databricks sync . "/Users/${WORKSPACE_EMAIL}/${APP_NAME}" --full \
  --exclude node_modules \
  --exclude .venv \
  --exclude __pycache__ \
  --exclude .git \
  --exclude .databricks \
  --exclude "frontend/src" \
  --exclude "frontend/public" \
  --exclude "frontend/node_modules" \
  --profile "${PROFILE}"

echo "=== Deploying app ==="
databricks apps deploy "${APP_NAME}" \
  --source-code-path "/Workspace/Users/${WORKSPACE_EMAIL}/${APP_NAME}" \
  --profile "${PROFILE}"

echo "=== Done! ==="
echo "App URL: Check 'databricks apps get ${APP_NAME} --profile ${PROFILE}' for the URL"
echo ""
echo "IMPORTANT: After first deploy, grant SP permissions:"
echo "  databricks apps get ${APP_NAME} --profile ${PROFILE} | jq -r '.service_principal.client_id'"
echo "  Then run GRANT USE CATALOG, USE SCHEMA, SELECT for the SP"
