#!/usr/bin/env bash
# One command from the project root: start the new version in a second container next to the running one, wait, and
# print a compact report of BOTH containers (secrets are removed) to paste back.
#
#   git fetch origin proxy-quality-scoring
#   git show origin/proxy-quality-scoring:scripts/run_and_report.sh | bash -s            # start + wait 25 min + report
#
# Modes (first argument, default "all"):
#   all     start + wait WAIT_MIN minutes + report
#   start   only start the second container (scripts/side_by_side.sh, the running one is not touched)
#   report  only the report (any time later: the window is the last WAIT_MIN+10 minutes)
# Settings: BRANCH, NAME (default threads_parser_new), RPS (cap of the new one while both run, 20), PARSER_CPUS (1.0),
#   WAIT_MIN (25), LOG_LINES (key log lines per container, 45), DRY_RUN=1 (print, do not start containers).
# Nothing is written in the running parser's directory. The report is also saved to ../${NAME}_report.txt.
set -uo pipefail

MODE="${1:-all}"
BRANCH="${BRANCH:-proxy-quality-scoring}"
NAME="${NAME:-threads_parser_new}"
WAIT_MIN="${WAIT_MIN:-25}"
LOG_LINES="${LOG_LINES:-45}"
DRY_RUN="${DRY_RUN:-0}"
export BRANCH NAME DRY_RUN

SRC="$PWD"
DEST="$(dirname "$SRC")/$NAME"
REPORT="$(dirname "$SRC")/${NAME}_report.txt"   # next to the project directories, not inside any of them

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
[ -f "$SRC/docker-compose.yml" ] || die "run this from the project root (docker-compose.yml not found in $SRC)"
case "$MODE" in all | start | report) ;; *) die "mode must be all, start or report" ;; esac

container_of() {  # container_of key value -> id of the running parser container of that compose project/dir
  docker ps -q --filter "label=$1=$2" --filter "label=com.docker.compose.service=parser" | head -1
}

start_new() {
  git -C "$SRC" fetch -q origin "$BRANCH" || die "git fetch failed"
  local tmp; tmp="$(mktemp)"
  git -C "$SRC" show "origin/$BRANCH:scripts/side_by_side.sh" > "$tmp" || die "scripts/side_by_side.sh is not in origin/$BRANCH"
  ( cd "$SRC" && bash "$tmp" </dev/null ) || die  # </dev/null: when this script itself comes from a pipe, no child may eat it "starting the second container failed (see above)"
  rm -f "$tmp"
}

latest_cycle() {  # one-line status of the newest "http cycle" of a container
  docker logs --since 15m "$1" 2>&1 | grep -E 'http cycle' | tail -1 | sed -E 's/.*\| ([0-9]+s \([^)]*\))$/\1/' | cut -c1-100 || true
}

status_line() {  # three different states: not running / running but no cycle finished yet / the newest cycle
  local id line
  id="$(container_of com.docker.compose.project "$NAME")"
  if [ -z "$id" ]; then
    echo "container is NOT running: docker compose -p $NAME logs --tail 50 parser (in $DEST)"
    return 0
  fi
  line="$(latest_cycle "$id")"
  echo "${line:-running, no cycle finished yet (the first one takes several minutes: the subscription nodes are tested first)}"
}

wait_phase() {
  [ "$WAIT_MIN" -gt 0 ] || return 0
  [ "$DRY_RUN" = "1" ] && { echo "DRY_RUN: would wait $WAIT_MIN minutes"; return 0; }
  echo; echo "== waiting $WAIT_MIN minutes (Ctrl-C is fine, run 'report' later); status every 5 minutes"
  local i
  for ((i = 1; i <= WAIT_MIN; i++)); do
    sleep 60
    if ((i % 5 == 0)); then
      printf '[%2d/%d min] new: %s\n' "$i" "$WAIT_MIN" "$(status_line)"
    fi
  done
}

# Remove what must not leave the machine: the subscription URL from .env, node links, long tokens.
redact() {
  local sub=""
  [ -f "$SRC/.env" ] && sub="$(grep -E '^VPN_SOURCES_EXTRA=' "$SRC/.env" | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'")"
  local filter=(sed -E
    -e 's#(vless|vmess|trojan|hysteria2|hy2|ss|tuic)://[^[:space:]"'"'"']+#<node-link>#g'
    -e 's#[A-Za-z0-9_-]{32,}#<token>#g'
    -e 's#(token|key|secret|password|passwd|auth)=[^&[:space:]]+#\1=<hidden>#gI')
  if [ -n "$sub" ]; then
    local esc; esc="$(printf '%s' "$sub" | sed -e 's/[][\.*^$/|#&]/\\&/g')"
    "${filter[@]}" -e "s#${esc}#<subscription-url>#g"
  else
    "${filter[@]}"
  fi
}

KEY_LINES='http mode|vpn harvest|user ids|url-check|http cycle|event loop lag|autotune|proxy quality|by source|replies tab|yield:|hot posts|traffic \(decoded\)|graphql tabs|graphql replies|blocked/bad|transport errors|timing per target|ERROR|Traceback|exception'

section_container() {  # section_container label id
  local label="$1" id="$2"
  echo; echo "################ $label ################"
  docker inspect --format 'name={{.Name}} status={{.State.Status}} started={{.State.StartedAt}} restarts={{.RestartCount}} image_created={{.Created}}' "$id" 2>&1
  echo "--- cpu / memory (3 samples)"
  local s
  for s in 1 2 3; do
    docker stats --no-stream --format 'cpu={{.CPUPerc}} mem={{.MemUsage}} pids={{.PIDs}}' "$id" 2>&1
    [ "$s" -lt 3 ] && sleep 4
  done
  echo "--- processes (cpu is the average since the process started)"
  docker top "$id" -eo pid,pcpu,rss,comm 2>&1 | { IFS= read -r header; echo "$header"; sort -k2 -nr | head -5; }
  echo "--- state files"
  docker exec "$id" sh -c 'ls -l /app/data 2>/dev/null | tail -n +2 | awk "{print \$5, \$9}"' 2>&1 | head -12
  echo "--- key log lines (last $LOG_LINES of the last $((WAIT_MIN + 10)) minutes)"
  docker logs --since "$((WAIT_MIN + 10))m" "$id" 2>&1 | grep -E "$KEY_LINES" | tail -n "$LOG_LINES" | cut -c1-420
  echo "--- repeated warnings/errors (count message)"
  docker logs --since "$((WAIT_MIN + 10))m" "$id" 2>&1 | grep -E 'WARNING|ERROR|Traceback' | sed -E 's/^[0-9-]+ [0-9:,]+ //' | cut -c1-160 | sort | uniq -c | sort -nr | head -8
}

report() {
  command -v docker >/dev/null || die "docker not found"
  {
    echo "REPORT $(date '+%Y-%m-%d %H:%M:%S %Z')  host: $(nproc) cpus, $(free -m 2>/dev/null | awk '/Mem:/ {print $2" MB ram, "$7" MB available"}'), load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)"
    echo "old dir: $SRC @ $(git -C "$SRC" rev-parse --short HEAD 2>/dev/null)   new dir: $DEST @ $(git -C "$DEST" rev-parse --short HEAD 2>/dev/null)"
    echo "docker: $(docker version --format '{{.Server.Version}}' 2>/dev/null), compose: $(docker compose version --short 2>/dev/null)"
    local old new
    old="$(container_of com.docker.compose.project.working_dir "$SRC")"
    new="$(container_of com.docker.compose.project "$NAME")"
    [ -n "$old" ] && section_container "OLD (running before)" "$old" || echo "(old container not found)"
    [ -n "$new" ] && section_container "NEW ($NAME)" "$new" || echo "(new container not found)"
    echo; echo "################ config of the new copy (config.home.yaml, no secrets) ################"
    grep -vE '^\s*#|^\s*$' "$DEST/config.home.yaml" 2>/dev/null
    echo "env keys only: $(grep -oE '^[A-Z_0-9]+=' "$SRC/.env" 2>/dev/null | tr -d '=' | tr '\n' ' ')"
  } 2>&1 | redact | tee "$REPORT"
  echo
  echo "== report saved to $REPORT (secrets removed). Paste everything between the REPORT line and this line."
}

case "$MODE" in
  start) start_new ;;
  report) report ;;
  all) start_new; wait_phase; report ;;
esac
