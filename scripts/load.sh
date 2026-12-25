#!/bin/sh
# Runs k6 in Docker. Local stack by default; set BASE_URL=https://your-host to test a deployment.
# Any setting in load/drop.js can be passed through: RESERVE_RPS=500 HOLD_SECONDS=30 npm run load
set -e
cd "$(dirname "$0")/.."
mkdir -p load/results
NET=""
[ -z "$BASE_URL" ] && NET="--network blinkut_default"
[ "$PROFILE" = smoke ] && N=500 || N=10000
curl -fsS "${BASE_URL:-http://localhost:${PORT:-8080}}/api/eval/setup" -H 'content-type: application/json' \
  -d "{\"store_id\":\"load-users\",\"product_id\":\"none\",\"stock\":0,\"users\":${USERS:-$N}}" -o load/results/users.json
exec docker run --rm -i $NET --user "$(id -u):$(id -g)" --ulimit nofile=65535:65535 -v "$PWD/load:/load" \
  -e BASE_URL="${BASE_URL:-http://edge}" -e PROFILE -e RESERVE_RPS -e BROWSE_RPS -e HOLD_SECONDS -e STORES -e PRODUCTS -e UNITS -e POLL_SHARE -e HOT_SHARE \
  grafana/k6 run --quiet --no-usage-report /load/drop.js
