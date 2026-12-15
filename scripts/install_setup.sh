#!/usr/bin/env bash
# Start the same setup on another machine from a bundle made by scripts/export_setup.sh:
#   REPO_URL=<git url of the repository> VPN_SOURCES_EXTRA=<your subscription URL> bash install_setup.sh parser_setup_<time>.tar.gz
# (get this script with: git show origin/proxy-quality-scoring:scripts/install_setup.sh > install_setup.sh, or copy it with the bundle)
#
# What it does: clones the repository into $DIR and checks out the EXACT commit that was running, puts the config files, targets.txt and a
# .env (secrets from the environment) in place, restores the state of every process (when the bundle has it and the machine has none),
# starts the same number of processes with the same shards, and sizes the CPU limits to this machine. Nothing outside $DIR is touched.
# Settings: DIR=$HOME/threads_parser  SHARDS=<n> CPUS_EACH=<cores> (default: the bundle's; the cores are reduced when this machine has fewer)
#   STORE_ENDPOINT=<url of the collector as seen from THIS machine>  DRY_RUN=1 or NO_START=1 (prepare everything, do not start)
# The collector: .env keeps the STORE_ENDPOINT of the old machine (http://127.0.0.1:9000/store_items = a collector on that machine). On another
# machine set STORE_ENDPOINT to where the collector is reachable from here (a tunnel/bridge to it, or a collector installed here).
set -uo pipefail
BUNDLE="${1:-}"
DIR="${DIR:-$HOME/threads_parser}"
DRY_RUN="${DRY_RUN:-0}"
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
[ -f "$BUNDLE" ] || die "usage: REPO_URL=... VPN_SOURCES_EXTRA=... bash install_setup.sh <parser_setup_*.tar.gz>"
for tool in git docker tar; do command -v "$tool" >/dev/null || die "$tool not found"; done
ver="$(docker compose version --short 2>/dev/null | sed 's/^v//')"
[ -n "$ver" ] || die "docker compose (v2) not found"
[ "$(printf '%s\n2.24.0\n' "$ver" | sort -V | head -1)" = "2.24.0" ] || die "docker compose $ver is too old: docker-compose.home.yml needs 2.24 or newer (the !reset tag)"

WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT
tar -xzf "$BUNDLE" -C "$WORK" || die "cannot unpack $BUNDLE"
B="$WORK/setup"; [ -f "$B/setup.env" ] || die "$BUNDLE is not a bundle of export_setup.sh"
bundle_value() { grep -E "^$1=" "$B/setup.env" | tail -1 | cut -d= -f2-; }   # not sourced: it must not overwrite SHARDS / CPUS_EACH given here
SHA="$(bundle_value SHA)"
echo "bundle: $(sed -n 1p "$B/MANIFEST.txt")"
echo "  code $SHA, $(bundle_value SHARDS) process(es) with $(bundle_value CPUS_EACH) cores each, shards '$(bundle_value PARSER_SHARDS)'"

# --- .env first (nothing is cloned or written into $DIR before the secrets and the sizing are settled) ---
ENVF="$WORK/env"; cp "$B/env.template" "$ENVF"
set_env() { local k="$1" v="$2" tmp; tmp="$(mktemp)"
  if grep -q "^${k}=" "$ENVF"; then awk -v k="$k" -v v="$v" 'BEGIN { FS = OFS = "=" } $1 == k { print k "=" v; next } { print }' "$ENVF" > "$tmp"
  else { cat "$ENVF"; printf '%s=%s\n' "$k" "$v"; } > "$tmp"; fi
  cat "$tmp" > "$ENVF"; rm -f "$tmp"; }
for key in $(grep '__SET_ME__' "$ENVF" | cut -d= -f1); do   # every secret of the old .env is taken from the environment variable of the same name
  [ -n "${!key:-}" ] && set_env "$key" "${!key}"
done
[ -n "${STORE_ENDPOINT:-}" ] && set_env STORE_ENDPOINT "$STORE_ENDPOINT"
if grep -q '__SET_ME__' "$ENVF"; then
  die "secrets still missing: $(grep '__SET_ME__' "$ENVF" | cut -d= -f1 | tr '\n' ' ')- pass each as an environment variable of the same name, e.g. VPN_SOURCES_EXTRA='https://...' bash install_setup.sh ..."
fi

SHARDS_N="${SHARDS:-$(bundle_value SHARDS)}"
case "$SHARDS_N" in 1 | 2 | 3) ;; *) die "SHARDS must be 1, 2 or 3 (the bundle says '$SHARDS_N')" ;; esac
CPUS="${CPUS_EACH:-$(bundle_value CPUS_EACH)}"
CORES="$(nproc)"
CPUS="$(awk -v c="$CPUS" -v n="$SHARDS_N" -v m="$CORES" 'BEGIN { cap = (m - 0.5) / n; if (c > cap) c = cap; if (c < 0.5) c = 0.5; printf "%.1f", c }')"
log "$SHARDS_N process(es) x $CPUS cores on this machine with $CORES cores"
if [ "$SHARDS_N" -ge 2 ]; then
  set_env PARSER_SHARD "0/$SHARDS_N"; set_env PARSER2_SHARD "1/$SHARDS_N"; [ "$SHARDS_N" = "3" ] && set_env PARSER3_SHARD "2/3"
else set_env PARSER_SHARD ""; fi
set_env PARSER_CPUS "$CPUS"; set_env PARSER2_CPUS "$CPUS"; set_env PARSER3_CPUS "$CPUS"

# --- code: exactly the commit that ran ---
if [ ! -d "$DIR/.git" ]; then
  [ -n "${REPO_URL:-}" ] || die "$DIR is not a clone: give REPO_URL=<git url>"
  git clone -q "$REPO_URL" "$DIR" || die "git clone failed"
fi
git -C "$DIR" fetch -q origin 2>/dev/null || log "WARNING: git fetch failed (offline? the commit may already be here)"
git -C "$DIR" checkout -q -f --detach "$SHA" 2>/dev/null || die "commit $SHA is not in the repository (was it pushed? see 'code:' in the manifest)"
log "code at $(git -C "$DIR" rev-parse --short HEAD)"

for f in config.yaml config.home.yaml targets.txt; do [ -f "$B/$f" ] && cp -p "$B/$f" "$DIR/$f"; done
[ -f "$DIR/proxies.txt" ] || : > "$DIR/proxies.txt"
[ -f "$DIR/targets.txt" ] || : > "$DIR/targets.txt"
mkdir -p "$DIR/vpn" "$DIR/proxy-results"
cp "$ENVF" "$DIR/.env"; chmod 600 "$DIR/.env"

if [ -d "$B/state" ]; then
  for d in data data2 data3; do
    [ -d "$B/state/$d" ] || continue
    case "$d:$SHARDS_N" in data2:1 | data3:1 | data3:2) continue ;; esac
    mkdir -p "$DIR/$d" "$DIR/debug${d#data}"
    if [ -z "$(ls -A "$DIR/$d" 2>/dev/null)" ]; then cp -p "$B/state/$d"/*.json "$DIR/$d/" 2>/dev/null && log "state restored into $d/ ($(ls "$DIR/$d" | wc -l) files)"
    else log "$d/ already has a state: kept"; fi
  done
fi
mkdir -p "$DIR/data" "$DIR/debug"; [ "$SHARDS_N" -ge 2 ] && mkdir -p "$DIR/data2" "$DIR/debug2"; [ "$SHARDS_N" -ge 3 ] && mkdir -p "$DIR/data3" "$DIR/debug3"

SERVICES=(parser); [ "$SHARDS_N" -ge 2 ] && SERVICES+=(parser2); [ "$SHARDS_N" -ge 3 ] && SERVICES+=(parser3)
CMD=(docker compose --profile p2 --profile p3 -f docker-compose.yml -f docker-compose.home.yml up -d --build "${SERVICES[@]}")
if [ "$DRY_RUN" = "1" ] || [ "${NO_START:-0}" = "1" ]; then log "not starting: cd $DIR && ${CMD[*]}"; exit 0; fi
( cd "$DIR" && "${CMD[@]}" < /dev/null ) || die "docker compose up failed"
cat <<EOT

Started. The first cycle takes 5-15 minutes (the subscription nodes are tested first). Check:
  cd $DIR && docker compose -f docker-compose.yml -f docker-compose.home.yml --profile p2 --profile p3 logs --tail 3 ${SERVICES[*]} | grep -E 'http cycle|owns only|ERROR'
Each process must say 'owns only its part' (when there are several), and sent/s should reach the old machine's level in about 30 minutes.
EOT
