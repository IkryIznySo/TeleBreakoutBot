#!/usr/bin/env bash
# Deploy the bot + dashboard to the Hetzner server (CAX11, arm64) next to quant-dca-live.
# Usage: ./deploy/deploy.sh [root@5.222.97.101]
# Needs key-based SSH. Never copies a local .env or cloudflared/; the server keeps its own.
set -euo pipefail
HOST="${1:-root@5.222.97.101}"
DIR=/opt/market-intelligence-bot
cd "$(dirname "$0")/.."

echo "==> Docker on $HOST"
ssh "$HOST" 'command -v docker >/dev/null || (curl -fsSL https://get.docker.com | sh)'

echo "==> Copy bundle"
tar --exclude=./data --exclude=./logs --exclude=./runtime --exclude=./cloudflared \
    --exclude=./.env --exclude=./.venv \
    --exclude='__pycache__' --exclude=./.pytest_cache --exclude=./.mypy_cache --exclude=./.ruff_cache \
    -czf - . | ssh "$HOST" "mkdir -p $DIR && tar -xzf - -C $DIR"

echo "==> Configure and start"
ssh "$HOST" bash -s <<EOF
set -euo pipefail
cd $DIR
if [ ! -f .env ]; then
  cp .env.example .env
  chmod 600 .env
  echo "Created $DIR/.env from .env.example (set MIB_TELEGRAM_* and MIB_DASH_* there)"
fi
mkdir -p data logs runtime
chown -R 10001:10001 data logs
chmod +x deploy/docker-stats.sh
install -m 644 deploy/raim-stats.service deploy/raim-stats.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now raim-stats.timer >/dev/null
services="bot dashboard"
[ -f cloudflared/config.yml ] && services="\$services cloudflared"
docker compose up -d --build --remove-orphans \$services
sleep 10
systemctl start raim-stats.service
docker compose ps
tail -n 2 logs/app.log || docker compose logs --tail=20 bot
EOF

echo "Logs:      ssh $HOST 'cd $DIR && docker compose logs -f --tail=100 bot'"
echo "Dashboard: https://raim.blacksnake.my.id  (or: ssh -N -L 8090:127.0.0.1:8090 $HOST  ->  http://127.0.0.1:8090)"
