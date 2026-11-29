#!/usr/bin/env bash
# Usage: scripts/export-dashboard.sh <stack-name>
# Writes the deployed dashboard's JSON to observability/dashboard.json, so the
# repository holds what is actually running (the source is in template.yaml).
set -euo pipefail
STACK="${1:?usage: $0 <stack-name>}"
cd "$(dirname "$0")/.."
export AWS_REGION="${AWS_REGION:-$(aws configure get region 2>/dev/null || echo eu-north-1)}" AWS_PAGER=""
NAME="$(aws cloudformation describe-stacks --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='DashboardName'].OutputValue" --output text)"
aws cloudwatch get-dashboard --dashboard-name "$NAME" --query DashboardBody --output text \
  | python3 -m json.tool > observability/dashboard.json
echo "wrote observability/dashboard.json (dashboard $NAME)"
