#!/usr/bin/env bash
# Usage: scripts/traffic.sh <stack-name> [requests]
# Sends a mix of requests so the dashboard, the metrics and the traces have
# data: orders (some duplicated), lookups, a few 400s and 404s. Every request
# carries an X-Correlation-Id (traffic-<n>), so one can be followed in the
# "one-request-by-correlation-id" query.
set -euo pipefail
STACK="${1:?usage: $0 <stack-name> [requests]}"
N="${2:-60}"
export AWS_REGION="${AWS_REGION:-$(aws configure get region 2>/dev/null || echo eu-north-1)}" AWS_PAGER=""
URL="$(aws cloudformation describe-stacks --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='AlbUrl'].OutputValue" --output text)"
RUN="$(date -u +%H%M%S)"
echo "==> $N rounds against $URL (event IDs evt-$RUN-<n>)"
for i in $(seq 1 "$N"); do
  cid="traffic-$RUN-$i"
  evt="evt-$RUN-$i"
  body="{\"orderId\":\"o-$i\",\"amount\":$((i % 50 + 1)).5}"
  h=(-H 'Content-Type: application/json' -H "X-Correlation-Id: $cid" -H "Idempotency-Key: $evt")
  curl -s -o /dev/null -w "POST /orders %{http_code}\n" -X POST "$URL/orders" "${h[@]}" -d "$body"
  if (( i % 5 == 0 )); then   # a duplicate: processed once, counted as DuplicatesSkipped
    curl -s -o /dev/null -w "POST /orders (duplicate) %{http_code}\n" -X POST "$URL/orders" "${h[@]}" -d "$body"
  fi
  if (( i % 7 == 0 )); then   # a 400
    curl -s -o /dev/null -w "POST /orders (no orderId) %{http_code}\n" -X POST "$URL/orders" \
      -H 'Content-Type: application/json' -H "X-Correlation-Id: $cid-bad" -d '{"amount":1}'
  fi
  curl -s -o /dev/null -w "GET /orders/{id} %{http_code}\n" -H "X-Correlation-Id: $cid" "$URL/orders/evt-$RUN-$(( i > 3 ? i - 3 : 1 ))"
  curl -s -o /dev/null -w "GET / %{http_code}\n" -H "X-Correlation-Id: $cid" "$URL/"
  sleep 1
done | sort | uniq -c
