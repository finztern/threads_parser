#!/usr/bin/env bash
# Start the parser with the own-subscription preset (docker-compose.home.yml + config.home.yaml), with the number of processes (shards) that fits this
# machine. Works at home and on a VPS. From a fresh clone:
#   git clone <repo> && cd <repo> && git checkout proxy-quality-scoring
#   cp .env.example .env        # put VPN_SOURCES_EXTRA=<your subscription> into it (and STORE_ENDPOINT=<collector as seen from this machine>)
#   bash scripts/up.sh
# Run it again any time (SHARDS=1 goes back to a single process). Settings: SHARDS=auto|1|2|3 (auto: one process per ~2.5 cores, at most 3)
#   CPUS_EACH=auto|<cores per process> (auto: up to 2.5, leaving half a core for the system)   DRY_RUN=1 (prepare and print, do not start)
# It writes PARSER_SHARD*/PARSER_CPUS* into .env, budget_hot_min (1500 / processes) into config.home.yaml, creates the data directories and starts the
# containers. The state (targets, userIDs, seen cache) starts empty: it fills in over hours; scripts/export_setup.sh + install_setup.sh carry it over.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
SHARDS="${SHARDS:-auto}"; CPUS_EACH="${CPUS_EACH:-auto}"; DRY_RUN="${DRY_RUN:-0}"
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

if [ ! -f .env ]; then
  cp .env.example .env && chmod 600 .env
  die ".env created from .env.example: put VPN_SOURCES_EXTRA=<your subscription> into it (and STORE_ENDPOINT=...), then run this again"
fi
grep -qE '^VPN_SOURCES_EXTRA=.+' .env || die "VPN_SOURCES_EXTRA is empty in .env (the subscription with vless/hysteria2 links)"
command -v docker >/dev/null || die "docker not found"
ver="$(docker compose version --short 2>/dev/null | sed 's/^v//')"
[ -n "$ver" ] || die "docker compose (v2) not found"
[ "$(printf '%s\n2.24.0\n' "$ver" | sort -V | head -1)" = "2.24.0" ] || die "docker compose $ver is too old: docker-compose.home.yml needs 2.24 or newer"

CORES="$(nproc)"
if [ "$SHARDS" = "auto" ]; then SHARDS="$(awk -v c="$CORES" 'BEGIN { n = int(c / 2.5); if (n < 1) n = 1; if (n > 3) n = 3; print n }')"; fi
case "$SHARDS" in 1 | 2 | 3) ;; *) die "SHARDS must be auto, 1, 2 or 3" ;; esac
if [ "$CPUS_EACH" = "auto" ]; then CPUS_EACH="$(awk -v c="$CORES" -v n="$SHARDS" 'BEGIN { x = (c - 0.5) / n; if (x > 2.5) x = 2.5; if (x < 0.5) x = 0.5; printf "%.1f", x }')"; fi
log "$CORES cores: $SHARDS process(es) x $CPUS_EACH cores"
awk -v c="$CORES" -v n="$SHARDS" -v x="$CPUS_EACH" 'BEGIN { if (n * x > c) printf "WARNING: %d x %.1f cores is more than this machine has (%d): the processes will fight for CPU\n", n, x, c }'

set_env() {  # set_env KEY value, in place in .env
  local k="$1" v="$2" tmp; tmp="$(mktemp)"
  if grep -q "^${k}=" .env; then awk -v k="$k" -v v="$v" 'BEGIN { FS = OFS = "=" } $1 == k { print k "=" v; next } { print }' .env > "$tmp"
  else { cat .env; printf '%s=%s\n' "$k" "$v"; } > "$tmp"; fi
  cat "$tmp" > .env; rm -f "$tmp"
}
if [ "$SHARDS" -ge 2 ]; then
  set_env PARSER_SHARD "0/$SHARDS"; set_env PARSER2_SHARD "1/$SHARDS"
  if [ "$SHARDS" = "3" ]; then set_env PARSER3_SHARD "2/3"; else set_env PARSER3_SHARD ""; fi
else set_env PARSER_SHARD ""; set_env PARSER2_SHARD ""; set_env PARSER3_SHARD ""; fi
set_env PARSER_CPUS "$CPUS_EACH"; set_env PARSER2_CPUS "$CPUS_EACH"; set_env PARSER3_CPUS "$CPUS_EACH"

HOT_EACH=$((1500 / SHARDS))
tmp="$(mktemp)"; sed "s|^budget_hot_min:.*|budget_hot_min: $HOT_EACH|" config.home.yaml > "$tmp" && cat "$tmp" > config.home.yaml; rm -f "$tmp"
[ -f targets.txt ] || : > targets.txt      # seed usernames; may stay empty, targets are discovered from the pages
[ -f proxies.txt ] || : > proxies.txt      # mounted read-only (Docker would create a directory otherwise)
mkdir -p vpn proxy-results data debug
[ "$SHARDS" -ge 2 ] && mkdir -p data2 debug2
[ "$SHARDS" -ge 3 ] && mkdir -p data3 debug3

SERVICES=(parser); [ "$SHARDS" -ge 2 ] && SERVICES+=(parser2); [ "$SHARDS" -ge 3 ] && SERVICES+=(parser3)
COMPOSE=(docker compose --profile p2 --profile p3 -f docker-compose.yml -f docker-compose.home.yml)
if [ "$DRY_RUN" = "1" ]; then log "DRY_RUN: ${COMPOSE[*]} up -d --build ${SERVICES[*]}"; exit 0; fi
"${COMPOSE[@]}" up -d --build "${SERVICES[@]}" < /dev/null || die "docker compose up failed"
[ "$SHARDS" -lt 3 ] && "${COMPOSE[@]}" stop parser3 < /dev/null >/dev/null 2>&1
[ "$SHARDS" -lt 2 ] && "${COMPOSE[@]}" stop parser2 < /dev/null >/dev/null 2>&1
cat <<EOT

Started: ${SERVICES[*]}. The first cycle takes 5-15 minutes (the subscription nodes are tested first). Look at it:
  docker compose -f docker-compose.yml -f docker-compose.home.yml --profile p2 --profile p3 logs --tail 4 ${SERVICES[*]} | grep -E 'http cycle|ERROR'
In ~30 minutes sent/s settles. Which exits work, how fast: scripts/measure_wire.sh (traffic), scripts/check_shards.sh (the shards).
EOT
