#!/usr/bin/env bash
# Runs on the host every 30 s (raim-stats.timer). Snapshots this project's containers for the
# dashboard, which has no Docker socket access: runtime/docker.json (latest) and
# runtime/docker_history.jsonl (bot CPU/memory, last ~24 h).
set -euo pipefail
DIR=${1:-/opt/market-intelligence-bot}
OUT=$DIR/runtime
mkdir -p "$OUT"
now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
# Deliberately no .Config.Env: container environments hold secrets.
fmt='{"state":{{json .State}},"restart_count":{{.RestartCount}},"created":{{json .Created}},"image":{{json .Config.Image}}}'

entries=()
bot_stats=null
for c in market-intelligence-bot raim-dashboard raim-cloudflared; do
  insp=$(docker inspect --format "$fmt" "$c" 2>/dev/null) || insp=null
  stats=null
  if [ "$insp" != null ]; then
    stats=$(docker stats --no-stream --format '{{json .}}' "$c" 2>/dev/null) || stats=null
  fi
  [ "$c" = market-intelligence-bot ] && bot_stats=$stats
  entries+=("\"$c\":{\"inspect\":$insp,\"stats\":$stats}")
done

tmp=$(mktemp "$OUT/.docker.json.XXXXXX")
( IFS=,; printf '{"collected_at":"%s","containers":{%s}}\n' "$now" "${entries[*]}" ) > "$tmp"
chmod 644 "$tmp"
mv "$tmp" "$OUT/docker.json"

HIST=$OUT/docker_history.jsonl
printf '{"t":"%s","stats":%s}\n' "$now" "$bot_stats" >> "$HIST"
if [ "$(wc -l < "$HIST")" -gt 3200 ]; then
  tail -n 2880 "$HIST" > "$HIST.tmp" && mv "$HIST.tmp" "$HIST"
fi
