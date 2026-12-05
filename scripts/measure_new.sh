#!/usr/bin/env bash
# One command from the project root of the RUNNING parser: put the newest code of the branch into the second container, run it
# next to the parser, measure it, print a short comparison with the parser as it was before. Nothing to do by hand:
#
#   git fetch origin proxy-quality-scoring && git show origin/proxy-quality-scoring:scripts/measure_new.sh | bash -s
#
# What it does (about 50 minutes: the first cycle needs 5-15 min, then MEASURE_MIN):
#   1. baseline: key log lines of the running parser (last 20 min) before anything is changed
#   2. pauses GraphQL in the running parser (graphql_tabs/graphql_hot: false in its config.home.yaml, edited in place; the original
#      is restored at the end, also on Ctrl-C or an error). The parser is NOT stopped, so its in-memory userIDs survive. Both
#      parsers use the same exits, so without this the old one would eat the GraphQL allowance of the new one.
#   3. updates ../$NAME (the second copy, created by side_by_side.sh when missing) to the branch, sets the recommended values in
#      its config.home.yaml, builds and starts it as compose project $NAME
#   4. waits for its first cycle, then MEASURE_MIN minutes; every 5 min a status line
#   5. report: old (before) vs new averages, CPU/memory, key log lines, repeated warnings; saved to ../${NAME}_measure.txt
# The new container keeps running afterwards. Secrets are removed from everything printed.
# Settings (environment): MEASURE_MIN=30 WARM_CYCLES=2 NAME=threads_parser_new BRANCH=proxy-quality-scoring PARSER_CPUS=1.0
#   RPS=35 (max_requests_per_second of the new one) HOT_MIN=1500 (floor of the hot-page budget) SYNC_STATE=1 (start the new one from the
#   old parser's budget/targets/hot posts/seen cache, see below) PAUSE_OLD=1 (0 = leave the old GraphQL alone) DRY_RUN=1
#   SYNC_STATE and PAUSE_OLD apply only while the old parser runs; without it only the second container is (re)started and compared with itself
#   PARSER_CPUS=<cores> (default: what the second container has now)
set -uo pipefail

BRANCH="${BRANCH:-proxy-quality-scoring}"
NAME="${NAME:-threads_parser_new}"
MEASURE_MIN="${MEASURE_MIN:-30}"
WARM_CYCLES="${WARM_CYCLES:-2}"
STARTUP_MAX_MIN="${STARTUP_MAX_MIN:-20}"
CPUS="${PARSER_CPUS:-}"  # empty: keep what the second container has now (1.0 when there is none)
PAUSE_OLD="${PAUSE_OLD:-1}"
RPS="${RPS:-35}"
HOT_MIN="${HOT_MIN:-1500}"
SYNC_STATE="${SYNC_STATE:-1}"
DRY_RUN="${DRY_RUN:-0}"
POLL_S="${POLL_S:-20}"
CFG="config.home.yaml"

SRC="$PWD"
DEST="$(dirname "$SRC")/$NAME"
REPORT="$(dirname "$SRC")/${NAME}_measure.txt"
WORK="$(mktemp -d)"
BACKUP="$WORK/old_config.backup"
RESTORED=0

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

[ -f "$SRC/docker-compose.yml" ] || die "run this from the project root of the running parser (docker-compose.yml not found in $SRC)"
[ -f "$SRC/$CFG" ] || die "$SRC/$CFG not found"
command -v docker >/dev/null || die "docker not found"
git -C "$SRC" fetch -q origin "$BRANCH" || die "git fetch origin $BRANCH failed"
SHA="$(git -C "$SRC" rev-parse "origin/$BRANCH")"

container_of() { docker ps -q --filter "label=$1=$2" --filter "label=com.docker.compose.service=parser" | head -1; }
OLD="$(container_of com.docker.compose.project.working_dir "$SRC")"   # may be empty: after the switch only the second copy runs
if [ -z "$CPUS" ]; then
  CPUS="$(docker inspect -f '{{.HostConfig.NanoCpus}}' "$(docker ps -aq --filter "label=com.docker.compose.project=$NAME" --filter "label=com.docker.compose.service=parser" | head -1)" 2>/dev/null | awk '$1 > 0 { printf "%.1f", $1 / 1e9; found = 1 } END { if (!found) printf "1.0" }')"
  [ -n "$CPUS" ] || CPUS="1.0"
fi

# In place on purpose ("cat >" keeps the inode): a single-file bind mount does not follow a replaced file.
set_key() {  # set_key file key value
  local f="$1" k="$2" v="$3" tmp; tmp="$(mktemp)"
  if grep -q "^${k}:" "$f"; then sed "s|^${k}:.*|${k}: ${v}|" "$f" > "$tmp"; else { cat "$f"; printf '%s: %s\n' "$k" "$v"; } > "$tmp"; fi
  cat "$tmp" > "$f"; rm -f "$tmp"
}
restore_old() {
  if [ "$RESTORED" = "0" ] && [ -f "$BACKUP" ]; then
    cat "$BACKUP" > "$SRC/$CFG" && RESTORED=1 && log "the old parser's $CFG is the original again"
  fi
}
trap 'restore_old; rm -rf "$WORK"' EXIT
trap 'echo; log "interrupted"; exit 130' INT TERM

# Move the second copy to $1 without losing the changes you made to its config files: they are merged (git merge-file) with the
# branch's new version of the same file; on a conflict your file is kept as it is (new keys then use the defaults in the code).
update_copy() {
  local sha="$1" old_head f others
  old_head="$(git -C "$DEST" rev-parse HEAD)"
  others="$(git -C "$DEST" status --porcelain --untracked-files=no | grep -v -E ' (config\.yaml|config\.home\.yaml)$' || true)"
  [ -z "$others" ] || die "other local changes in $DEST would be lost, look at: git -C $DEST status"
  for f in config.yaml config.home.yaml; do
    if ! git -C "$DEST" diff --quiet -- "$f"; then
      cp -p "$DEST/$f" "$WORK/mine_$f"
      git -C "$DEST" show "$old_head:$f" > "$WORK/base_$f"
    fi
  done
  git -C "$DEST" checkout -q -f --detach "$sha" || die "could not move $DEST to ${sha:0:8}"
  for f in config.yaml config.home.yaml; do
    [ -f "$WORK/mine_$f" ] || continue
    git -C "$DEST" show "$sha:$f" > "$WORK/theirs_$f"
    cp "$WORK/mine_$f" "$WORK/merged_$f"
    if git merge-file -q "$WORK/merged_$f" "$WORK/base_$f" "$WORK/theirs_$f"; then
      cat "$WORK/merged_$f" > "$DEST/$f"
      log "$f of the second copy: your changes kept, new settings of the branch added"
    else
      cat "$WORK/mine_$f" > "$DEST/$f"
      log "WARNING: $f of the second copy: your changes conflict with the branch's, your file is kept as it was"
    fi
  done
}

redact() {
  sed -E -e 's#(vless|vmess|trojan|hysteria2|hy2|ss|tuic)://[^[:space:]"]+#<node-link>#g' -e 's#[A-Za-z0-9_-]{40,}#<token>#g' \
         -e 's#(token|key|secret|password|auth)=[^&[:space:]]+#\1=<hidden>#gI'
}

KEY='http cycle|event loop lag|autotune|proxy quality|traffic \(decoded\)|graphql tabs|blocked/bad pages|transport errors|user ids|vpn harvest|ERROR|Traceback'

# key log lines of a container since a moment ("--since" accepts 20m or an RFC3339 time)
keylines() { docker logs --since "$2" "$1" 2>&1 | grep -E "$KEY" | cut -c1-420; }

# Averages over the cycles after the first WARM cycles: reads key log lines on stdin, prints "name value" lines.
stats() {  # stats WARM
  awk -v warm="$1" '
    function add(k, v) { sum[k] += v; cnt[k]++; if (!(k in mx) || v > mx[k]) mx[k] = v }
    /http cycle:/ { cycles++ }
    cycles <= warm { next }
    /http cycle:/ {
      if (match($0, /requests=[0-9]+/)) add("requests_per_cycle", substr($0, RSTART + 9, RLENGTH - 9))
      if (match($0, /proxies_ok=[0-9]+\/[0-9]+/)) { split(substr($0, RSTART + 11, RLENGTH - 11), p, "/"); add("proxies_ok_pct", 100 * p[1] / p[2]) }
      if (match($0, /\([0-9.]+ sent\/s, [0-9.]+ req\/s\)/)) { s = substr($0, RSTART + 1, RLENGTH - 2); split(s, q, " "); add("sent_per_s", q[1]); add("req_per_s", q[3]) }
    }
    /event loop lag: max=/ { if (match($0, /max=[0-9.]+/)) add("loop_lag_s", substr($0, RSTART + 4, RLENGTH - 4)) }
    /traffic \(decoded\)/ { if (match($0, /[0-9.]+ MB\/s/)) add("decoded_MB_per_s", substr($0, RSTART, RLENGTH - 5)) }
    /blocked\/bad pages/ { v = 0; if (match($0, /[0-9]+x 401_gql/)) v = substr($0, RSTART, RLENGTH - 8) + 0; add("401_gql_per_cycle", v) }
    /graphql tabs:/ {
      if (match($0, /ok=[0-9]+/)) add("gql_tab_ok_per_cycle", substr($0, RSTART + 3, RLENGTH - 3))
      if (match($0, /fallback_to_page=[0-9]+/)) add("gql_tab_to_page_per_cycle", substr($0, RSTART + 17, RLENGTH - 17))
      if (match($0, /no free exit=[0-9]+/)) add("no_free_exit_per_cycle", substr($0, RSTART + 13, RLENGTH - 13))
      if (match($0, /exits rested=[0-9]+/)) add("exits_rested_per_cycle", substr($0, RSTART + 13, RLENGTH - 13))
    }
    END {
      printf "cycles_counted %d\n", (cycles > warm ? cycles - warm : 0)
      for (k in sum) printf "%s %.2f\n", k, sum[k] / cnt[k]
      if ("loop_lag_s" in mx) printf "loop_lag_max_s %.2f\n", mx["loop_lag_s"]
    }'
}

# ---------------------------------------------------------------------------------------------------------------------------
log "old parser ${OLD:0:12}, branch $BRANCH @ ${SHA:0:8}; report: $REPORT"
# The "before" numbers: the old parser; when it is not running (after the switch) the second container itself, as it was before this run.
BASE_C="$OLD"; BASE_LABEL="old (before)"
if [ -z "$BASE_C" ]; then BASE_C="$(container_of com.docker.compose.project "$NAME")"; BASE_LABEL="before (same)"; fi
if [ -n "$BASE_C" ]; then keylines "$BASE_C" 20m > "$WORK/old_lines.txt"; else : > "$WORK/old_lines.txt"; fi
stats 0 < "$WORK/old_lines.txt" > "$WORK/old.kv"
HOSTINFO="$(nproc) cpus, load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null), $(free -m 2>/dev/null | awk '/Mem:/ {print $7" MB available"}')"

COPY_EXISTS=0; [ -e "$DEST/.git" ] && COPY_EXISTS=1
if [ "$COPY_EXISTS" = "1" ]; then  # fails early, before the old parser is touched
  update_copy "$SHA"
  log "$DEST is at ${SHA:0:8}"
fi

if [ "$PAUSE_OLD" = "1" ] && [ -n "$OLD" ]; then
  cp -p "$SRC/$CFG" "$BACKUP"
  set_key "$SRC/$CFG" graphql_tabs false
  set_key "$SRC/$CFG" graphql_hot false
  log "GraphQL paused in the old parser (it keeps running; restored at the end)"
fi

if [ "$COPY_EXISTS" = "0" ]; then
  log "no second copy yet: creating it with side_by_side.sh"
  git -C "$SRC" show "origin/$BRANCH:scripts/side_by_side.sh" | NAME="$NAME" BRANCH="$BRANCH" PARSER_CPUS="$CPUS" DRY_RUN="$DRY_RUN" bash -s || die "side_by_side.sh failed"
fi
if [ -f "$DEST/$CFG" ]; then
  set_key "$DEST/$CFG" autotune_ok_backoff 0.60   # own nodes: a fifth resting after errors is normal, not a sick pool
  set_key "$DEST/$CFG" autotune_ok_raise 0.70
  set_key "$DEST/$CFG" graphql_tabs true
  set_key "$DEST/$CFG" graphql_hot false
  set_key "$DEST/$CFG" max_requests_per_second "$RPS"
  set_key "$DEST/$CFG" budget_hot_min "$HOT_MIN"
fi

# The second copy has the state of the day it was created (the auto-budget hill-climbs from it, and it drifted to few hot pages). With
# SYNC_STATE it starts from the running parser's current files instead; its own user_ids.json (the old parser has none on disk) stays.
if [ "$SYNC_STATE" = "1" ] && [ -n "$OLD" ] && [ -d "$SRC/data" ] && [ -d "$DEST/data" ]; then
  log "stopping the second container to copy the old parser's state (budget, targets, hot posts, seen cache)"
  [ "$DRY_RUN" = "1" ] || ( cd "$DEST" && docker compose -p "$NAME" -f docker-compose.yml -f docker-compose.home.yml stop parser < /dev/null >/dev/null 2>&1 ) || true
  for f in budget.json targets_state.json hot_posts.json seen_cache.json; do
    [ -f "$SRC/data/$f" ] && [ "$DRY_RUN" != "1" ] && cp -p "$SRC/data/$f" "$DEST/data/$f" && log "copied $f"
  done
fi

T_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
if [ "$DRY_RUN" = "1" ]; then
  log "DRY_RUN: would run: cd $DEST && PARSER_CPUS=$CPUS docker compose -p $NAME -f docker-compose.yml -f docker-compose.home.yml up -d --build parser"
else
  ( cd "$DEST" && PARSER_CPUS="$CPUS" docker compose -p "$NAME" -f docker-compose.yml -f docker-compose.home.yml up -d --build parser < /dev/null ) \
    || die "docker compose up failed"
fi
NEW="$(container_of com.docker.compose.project "$NAME")"
[ -n "$NEW" ] || { [ "$DRY_RUN" = "1" ] || die "the new container is not running"; }

status_line() {
  local line; line="$(docker logs --since 15m "$NEW" 2>&1 | grep 'http cycle' | tail -1 | sed -E 's/.*\| ([0-9]+s \([^)]*\))$/\1/' | cut -c1-100 || true)"
  echo "${line:-no cycle finished yet}"
}
if [ "$DRY_RUN" != "1" ]; then
  log "waiting for the first cycle of the new container (max ${STARTUP_MAX_MIN} min: the subscription nodes are tested first)"
  waited=0
  while [ "$waited" -lt $((STARTUP_MAX_MIN * 60)) ]; do
    [ "$(docker logs --since "$T_START" "$NEW" 2>&1 | grep -c 'http cycle' || true)" -ge 1 ] && break
    sleep "$POLL_S"; waited=$((waited + POLL_S))
  done
  log "measuring for ${MEASURE_MIN} min (the first ${WARM_CYCLES} cycles are not counted)"
  t=0
  while [ "$t" -lt "$MEASURE_MIN" ]; do
    sleep 60; t=$((t + 1))
    [ $((t % 5)) -eq 0 ] && log "[$t/$MEASURE_MIN min] new: $(status_line)"
  done
fi

# --- report ---
[ -n "$NEW" ] && keylines "$NEW" "$T_START" > "$WORK/new_lines.txt" || : > "$WORK/new_lines.txt"
stats "$WARM_CYCLES" < "$WORK/new_lines.txt" > "$WORK/new.kv"
restore_old

{
  echo "MEASURE REPORT $(date '+%Y-%m-%d %H:%M:%S %Z')   host: $HOSTINFO"
  echo "branch $BRANCH @ ${SHA:0:8}; new container ${NEW:0:12} (cpus $CPUS); measured ${MEASURE_MIN} min after its first cycle, first ${WARM_CYCLES} cycles skipped"
  if [ -n "$OLD" ]; then echo "old parser: GraphQL paused during the run: $([ "$PAUSE_OLD" = "1" ] && echo yes || echo no); its numbers below are from the 20 min BEFORE the pause"
  else echo "no old parser running: the left column is this container's own last 20 min before the run (different settings, same state)"; fi
  echo
  echo "== 1. averages per cycle"
  awk -v lab="$BASE_LABEL" 'FNR==NR { o[$1] = $2; next } { n[$1] = $2; keys[$1] = 1 } END {
         for (k in o) keys[k] = 1
         printf "%-28s %12s %12s\n", "metric", lab, "new"
         split("cycles_counted sent_per_s req_per_s requests_per_cycle proxies_ok_pct decoded_MB_per_s loop_lag_s loop_lag_max_s 401_gql_per_cycle gql_tab_ok_per_cycle gql_tab_to_page_per_cycle no_free_exit_per_cycle exits_rested_per_cycle", order, " ")
         for (i = 1; i in order; i++) { k = order[i]; if (k in keys) printf "%-28s %12s %12s\n", k, (k in o ? o[k] : "-"), (k in n ? n[k] : "-") }
       }' "$WORK/old.kv" "$WORK/new.kv"
  echo
  echo "== 2. CPU / memory of the new container (3 samples), processes"
  if [ -n "$NEW" ]; then
    for s in 1 2 3; do docker stats --no-stream --format 'cpu={{.CPUPerc}} mem={{.MemUsage}} pids={{.PIDs}}' "$NEW" 2>&1; [ "$s" -lt 3 ] && sleep 4; done
    docker top "$NEW" -eo pid,pcpu,rss,comm 2>&1 | { IFS= read -r h; echo "$h"; sort -k2 -nr | head -5; }
  fi
  echo
  echo "== 3. last key log lines of the new container"
  tail -n 18 "$WORK/new_lines.txt"
  echo
  echo "== 4. repeated warnings/errors of the new container (count message)"
  [ -n "$NEW" ] && docker logs --since "$T_START" "$NEW" 2>&1 | grep -E 'WARNING|ERROR|Traceback' | sed -E 's/^[0-9-]+ [0-9:,]+ //' | cut -c1-150 | sort | uniq -c | sort -nr | head -6
} 2>&1 | redact | tee "$REPORT"
echo
echo "== saved to $REPORT. Paste everything from the MEASURE REPORT line. The new container keeps running ($NAME);"
echo "   to switch for good: stop the old one (docker compose stop parser in $SRC), then raise max_requests_per_second in $DEST/$CFG."
