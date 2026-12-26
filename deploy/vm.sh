#!/bin/sh
# Run on a fresh Linux VM (8 vCPU and 16 GB recommended, 4 and 8 GB minimum) with Docker installed,
# after pointing a DNS name at it:   DOMAIN=blinkut.example.com deploy/vm.sh
set -e
cd "$(dirname "$0")/.."
: "${DOMAIN:?usage: DOMAIN=your.host deploy/vm.sh}"
if [ ! -f .env ]; then
  umask 077
  s() { openssl rand -hex 24; }
  cat > .env <<EOF
DOMAIN=$DOMAIN
POSTGRES_PASSWORD=$(s)
JWT_SECRET=$(s)
INTERNAL_TOKEN=$(s)
OPS_TOKEN=$(s)
WEBHOOK_SECRET=whsec_aiopen_r2_test
EVAL_HOOKS=true
CHAOS_ENABLED=true
ANTHROPIC_API_KEY=
EOF
  echo "wrote .env with fresh secrets"
fi
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build --wait
# nginx.conf is a mounted file: after a git pull the running container still has the old one.
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-deps --force-recreate --wait edge
echo "API:       https://$DOMAIN"
echo "Dashboard: https://$DOMAIN/ops   (OPS_TOKEN is in .env)"
