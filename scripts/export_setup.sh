#!/usr/bin/env bash
# Take a snapshot of the setup that works on this machine, to start the same on another one (scripts/install_setup.sh):
#   git fetch origin proxy-quality-scoring && git show origin/proxy-quality-scoring:scripts/export_setup.sh | bash -s
# Run it from the project root (or anywhere: the running containers are found by their compose labels). It writes
# ~/parser_setup_<time>.tar.gz and prints the manifest. Nothing is stopped or changed.
#
# In the bundle: the exact commit that is running, the config files (config.yaml, config.home.yaml), targets.txt, .env with the secrets
# replaced by __SET_ME__ (the subscription URL, tokens), how many processes run with which shard and CPU limit, and (WITH_STATE=1, the default)
# the state files of every process (targets, hot posts, seen cache, userIDs, budget), so the new machine does not start cold.
# Settings: NAME=threads_parser_new (compose project; the project of the "parser" container of this directory when that is not running), WITH_STATE=1
set -uo pipefail
NAME="${NAME:-threads_parser_new}"
WITH_STATE="${WITH_STATE:-1}"
STAMP="$(date +%Y%m%d_%H%M%S)"
OUT="$HOME/parser_setup_${STAMP}.tar.gz"
STAGE="$(mktemp -d)"; trap 'rm -rf "$STAGE"' EXIT
S="$STAGE/setup"; mkdir -p "$S"
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
command -v docker >/dev/null || die "docker not found"

find_container() {  # find_container service [project] -> container id
  docker ps -q --filter "label=com.docker.compose.service=$1" ${2:+--filter "label=com.docker.compose.project=$2"} | head -1
}
PROJECT="$NAME"
CID1="$(find_container parser "$PROJECT")"
if [ -z "$CID1" ]; then  # the parser of this directory
  CID1="$(docker ps -q --filter "label=com.docker.compose.project.working_dir=$PWD" --filter "label=com.docker.compose.service=parser" | head -1)"
  [ -n "$CID1" ] && PROJECT="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$CID1")"
fi
[ -n "$CID1" ] || die "no running parser container found (project $NAME, nor the one of this directory)"
PROJ_DIR="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' "$CID1")"
[ -d "$PROJ_DIR" ] || die "project directory $PROJ_DIR not found"
CID2="$(find_container parser2 "$PROJECT")"; CID3="$(find_container parser3 "$PROJECT")"

owned_pct() {  # share (%) of the names in this process's state file that its OWN shard owns by the code's rule; "n/a" = no shard or no file.
  # The log line "owns only its part" is not used: it is printed once at start and is gone as soon as the log rotates (it was, after 3 days).
  docker exec -i "$1" python3 - <<'PY' 2>/dev/null || echo "n/a"
import json, os, sys
sys.path.insert(0, os.getenv("APP_CODE", "/app"))
from scraper.shard import make_owner
owner = make_owner(os.getenv("PARSER_SHARD", ""))
try:
    names = list(json.load(open(os.getenv("APP_DIR", "/app") + "/data/targets_state.json")).get("targets", {}))
except Exception:
    names = []
print("n/a" if owner is None or not names else round(100 * sum(1 for n in names if owner(n)) / len(names)))
PY
}

envof() { docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$1" 2>/dev/null; }
mask_url() { sed -E 's#(https?://)[^/@]*@#\1***@#'; }
SECRET_KEYS='[A-Za-z0-9_]*(SUB|TOKEN|SECRET|PASS|KEY|SOURCES_EXTRA)[A-Za-z0-9_]*'

SHA="$(git -C "$PROJ_DIR" rev-parse HEAD 2>/dev/null || echo unknown)"
DESC="$(git -C "$PROJ_DIR" describe --tags --always 2>/dev/null || echo "$SHA")"
REMOTE="$(git -C "$PROJ_DIR" remote get-url origin 2>/dev/null | mask_url)"
BRANCHES="$(git -C "$PROJ_DIR" branch -r --contains "$SHA" 2>/dev/null | sed 's/^ *//' | head -3 | tr '\n' ' ')"

N=0; SHARD_LIST=""; CPU_LIST=""
{
  echo "SETUP SNAPSHOT $(date '+%Y-%m-%d %H:%M:%S %Z')"
  echo "host: $(nproc) cpus, $(free -m 2>/dev/null | awk '/Mem:/ {print $2" MB ram"}'), load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null); docker $(docker version --format '{{.Server.Version}}' 2>/dev/null), compose $(docker compose version --short 2>/dev/null)"
  echo "project: $PROJECT in $PROJ_DIR"
  echo "code: $SHA ($DESC), contained in: ${BRANCHES:-no remote branch known}"
  echo "repo: ${REMOTE:-unknown}"
  echo
  echo "== processes"
  for id in $CID1 $CID2 $CID3; do
    [ -n "$id" ] || continue
    N=$((N + 1))
    svc="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$id")"
    cpus="$(docker inspect -f '{{.HostConfig.NanoCpus}}' "$id" | awk '{ printf "%.1f", $1 / 1e9 }')"
    shares="$(docker inspect -f '{{.HostConfig.CpuShares}}' "$id")"
    shard="$(envof "$id" | grep -E '^PARSER_SHARD=' | head -1 | cut -d= -f2-)"
    owned="$(owned_pct "$id")"
    started="$(docker inspect -f '{{.State.StartedAt}}' "$id")"
    last="$(docker logs --since 30m "$id" 2>&1 | grep 'http cycle' | tail -1 | sed -E 's/.*(requests=[0-9]+).*(known=[0-9]+).*\| ([0-9]+s \(.*\))$/\1 \2 \3/' | cut -c1-120)"
    echo "  $svc (${id:0:12}): cpus=$cpus cpu_shares=$shares PARSER_SHARD='${shard}' state-names-owned-by-its-shard=${owned}% started=$started"
    echo "      last cycle: ${last:-none in the last 30 min}"
    SHARD_LIST="$SHARD_LIST${SHARD_LIST:+,}${shard:-}"; CPU_LIST="$CPU_LIST${CPU_LIST:+,}$cpus"
    if [ "$N" -ge 2 ]; then
      if [ -z "${shard:-}" ] || [ "$owned" = "n/a" ]; then echo "  WARNING: $svc has no working shard (PARSER_SHARD='${shard:-}', owned: $owned): it fetches everything the others fetch (items would be sent twice)"
      elif [ "$owned" -lt 95 ]; then echo "  WARNING: $svc keeps names of other shards (only $owned% are its own): the sharding is not active"; fi
    fi
  done
  echo
  echo "== config.home.yaml (the lines in effect)"; grep -vE '^\s*#|^\s*$' "$PROJ_DIR/config.home.yaml" 2>/dev/null
  echo
  echo "== config files compared with the code of that commit (empty = as in the repository)"
  git -C "$PROJ_DIR" diff --stat -- config.yaml config.home.yaml 2>/dev/null | tail -3
  echo
  echo "== .env keys (secret values are not shown)"
  grep -vE '^\s*#|^\s*$' "$PROJ_DIR/.env" 2>/dev/null | sed -E "s/^(${SECRET_KEYS})=.*/\1=__SET_ME__/I" | mask_url
  echo
  echo "== state files"
  for d in data data2 data3; do [ -d "$PROJ_DIR/$d" ] && echo "  $d: $(cd "$PROJ_DIR/$d" && ls -l ./*.json 2>/dev/null | awk '{printf "%s %.1fMB; ", $9, $5/1048576}')"; done
} > "$S/MANIFEST.txt" 2>&1

{ grep -vE '^\s*$' "$PROJ_DIR/.env" 2>/dev/null || true; } | sed -E "s/^(${SECRET_KEYS})=.*/\1=__SET_ME__/I" > "$S/env.template"
for f in config.yaml config.home.yaml targets.txt; do [ -f "$PROJ_DIR/$f" ] && cp -p "$PROJ_DIR/$f" "$S/$f"; done
cat > "$S/setup.env" <<EOT
SHA=$SHA
SHARDS=$N
PARSER_SHARDS=$SHARD_LIST
CPUS_EACH=$(echo "$CPU_LIST" | cut -d, -f1)
PROJECT=$PROJECT
EOT
if [ "$WITH_STATE" = "1" ]; then
  for d in data data2 data3; do
    [ -d "$PROJ_DIR/$d" ] || continue
    mkdir -p "$S/state/$d"
    for f in targets_state.json hot_posts.json seen_cache.json user_ids.json budget.json; do [ -f "$PROJ_DIR/$d/$f" ] && cp -p "$PROJ_DIR/$d/$f" "$S/state/$d/$f"; done
  done
fi
tar -C "$STAGE" -czf "$OUT" setup || die "could not write $OUT"
cat "$S/MANIFEST.txt"
echo
echo "== bundle: $OUT ($(du -h "$OUT" | cut -f1)); secrets removed (check: tar -xzOf $OUT setup/env.template)"
echo "   on the new machine:  REPO_URL=<git url> VPN_SOURCES_EXTRA=<subscription> bash install_setup.sh $(basename "$OUT")"
