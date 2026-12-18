#!/usr/bin/env bash
# Run the parser as SHARDS processes on this machine (each owns the usernames with crc32 % SHARDS == i), give each CPUS_EACH cores and
# measure the TOTAL. One asyncio loop tops out at ~60-85 req/s whatever CPU limit the container has, so a rate beyond that needs more
# processes. From the project root of the machine (the second copy ../threads_parser_new is used):
#
#   git fetch origin proxy-quality-scoring && git show origin/proxy-quality-scoring:scripts/scale_test.sh | SHARDS=2 CPUS_EACH=2.5 bash -s
#
# What it does (about 50 minutes: first cycles need 5-15 min, then MEASURE_MIN):
#   1. baseline: key log lines of the single second container (last 20 min)
#   2. moves ../$NAME to the branch (your changes in its config files are kept), sets the values below in its config.home.yaml
#      and .env, copies the state (targets, hot posts, seen cache, userIDs, budget) into data2/ data3/ when they are empty
#   3. starts parser, parser2 (parser3 with SHARDS=3) as compose project $NAME, waits for their first cycles, measures
#   4. report: one column per process and the TOTAL, CPU of every container; saved to ../${NAME}_scale.txt
# SHARDS=1 goes back to a single process (stops parser2/parser3, empties PARSER_SHARD).
# Values it sets per process (environment to change): CONC=100 CONC_MIN=40 CONC_MAX=220 (http_concurrency*), RPS=0 (max_requests_per_second,
#   0 = none), SEND_RATE=160 (target_rate_per_second), VPN_KEEP=100 VPN_CANDIDATES=250 (exits per process), HOT_MIN=1500 (budget_hot_min of
#   the whole pool, divided by SHARDS), MEASURE_MIN=30 WARM_CYCLES=2 DRY_RUN=1
set -uo pipefail

BRANCH="${BRANCH:-proxy-quality-scoring}"
NAME="${NAME:-threads_parser_new}"
SHARDS="${SHARDS:-2}"
CPUS_EACH="${CPUS_EACH:-2.5}"
MEASURE_MIN="${MEASURE_MIN:-30}"
WARM_CYCLES="${WARM_CYCLES:-2}"
STARTUP_MAX_MIN="${STARTUP_MAX_MIN:-25}"
CONC="${CONC:-100}"; CONC_MIN="${CONC_MIN:-40}"; CONC_MAX="${CONC_MAX:-220}"
RPS="${RPS:-0}"; SEND_RATE="${SEND_RATE:-160}"
VPN_KEEP="${VPN_KEEP:-100}"; VPN_CANDIDATES="${VPN_CANDIDATES:-250}"
HOT_MIN="${HOT_MIN:-1500}"
DRY_RUN="${DRY_RUN:-0}"
AUDIT="${AUDIT:-1}"
POLL_S="${POLL_S:-20}"
CFG="config.home.yaml"

SRC="$PWD"
DEST="$(dirname "$SRC")/$NAME"
REPORT="$(dirname "$SRC")/${NAME}_scale.txt"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
trap 'echo; echo "interrupted"; exit 130' INT TERM

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
case "$SHARDS" in 1 | 2 | 3) ;; *) die "SHARDS must be 1, 2 or 3" ;; esac

[ -f "$SRC/docker-compose.yml" ] || die "run this from the project root (docker-compose.yml not found in $SRC)"
[ -e "$DEST/.git" ] || die "the second copy $DEST does not exist: run scripts/measure_new.sh (or side_by_side.sh) first"
command -v docker >/dev/null || die "docker not found"
git -C "$SRC" fetch -q origin "$BRANCH" || die "git fetch origin $BRANCH failed"
SHA="$(git -C "$SRC" rev-parse "origin/$BRANCH")"

set_key() {  # set_key file key value (yaml "key: value", in place)
  local f="$1" k="$2" v="$3" tmp; tmp="$(mktemp)"
  if grep -q "^${k}:" "$f"; then sed "s|^${k}:.*|${k}: ${v}|" "$f" > "$tmp"; else { cat "$f"; printf '%s: %s\n' "$k" "$v"; } > "$tmp"; fi
  cat "$tmp" > "$f"; rm -f "$tmp"
}
set_env() {  # set_env KEY value in $DEST/.env
  local f="$DEST/.env" k="$1" v="$2" tmp; tmp="$(mktemp)"
  if grep -q "^${k}=" "$f" 2>/dev/null; then sed "s|^${k}=.*|${k}=${v}|" "$f" > "$tmp"; else { cat "$f" 2>/dev/null; printf '%s=%s\n' "$k" "$v"; } > "$tmp"; fi
  cat "$tmp" > "$f"; rm -f "$tmp"
}
service_container() { docker ps -q --filter "label=com.docker.compose.project=$NAME" --filter "label=com.docker.compose.service=$1" | head -1; }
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

redact() {
  sed -E -e 's#(vless|vmess|trojan|hysteria2|hy2|ss|tuic)://[^[:space:]"]+#<node-link>#g' -e 's#[A-Za-z0-9_-]{40,}#<token>#g' \
         -e 's#(token|key|secret|password|auth)=[^&[:space:]]+#\1=<hidden>#gI'
}
KEY='http cycle|event loop lag|autotune|traffic \(decoded\)|graphql tabs|blocked/bad pages|ERROR|Traceback|shard'
keylines() { docker logs --since "$2" "$1" 2>&1 | grep -E "$KEY" | cut -c1-420; }

update_copy() {  # as in measure_new.sh: keep the user's changes in the copy's config files
  local sha="$1" old_head f others
  old_head="$(git -C "$DEST" rev-parse HEAD)"
  others="$(git -C "$DEST" status --porcelain --untracked-files=no | grep -v -E ' (config\.yaml|config\.home\.yaml)$' || true)"
  [ -z "$others" ] || die "other local changes in $DEST would be lost, look at: git -C $DEST status"
  for f in config.yaml config.home.yaml; do
    if ! git -C "$DEST" diff --quiet -- "$f"; then cp -p "$DEST/$f" "$WORK/mine_$f"; git -C "$DEST" show "$old_head:$f" > "$WORK/base_$f"; fi
  done
  git -C "$DEST" checkout -q -f --detach "$sha" || die "could not move $DEST to ${sha:0:8}"
  for f in config.yaml config.home.yaml; do
    [ -f "$WORK/mine_$f" ] || continue
    git -C "$DEST" show "$sha:$f" > "$WORK/theirs_$f"; cp "$WORK/mine_$f" "$WORK/merged_$f"
    if git merge-file -q "$WORK/merged_$f" "$WORK/base_$f" "$WORK/theirs_$f"; then cat "$WORK/merged_$f" > "$DEST/$f"
    else cat "$WORK/mine_$f" > "$DEST/$f"; log "WARNING: $f: your changes conflict with the branch's, your file is kept as it was"; fi
  done
}

stats() {  # stats WARM < key lines  -> "name value" lines (averages over the VALID cycles after the first WARM)
  # A cycle with fewer than 50 requests or an empty exit pool (proxies_ok=0/0) is an idle one (no exits yet): it counts for nothing, together
  # with the lines that belong to it. In one test a process spent 20 minutes in such cycles and 515 of them spoiled its average.
  awk -v warm="$1" '
    function add(k, v) { sum[k] += v; cnt[k]++; if (!(k in mx) || v > mx[k]) mx[k] = v }
    BEGIN { skipping = 1 }
    /http cycle:/ {
      req = 0; den = 0; ok = 0
      if (match($0, /requests=[0-9]+/)) req = substr($0, RSTART + 9, RLENGTH - 9) + 0
      if (match($0, /proxies_ok=[0-9]+\/[0-9]+/)) { split(substr($0, RSTART + 11, RLENGTH - 11), p, "/"); ok = p[1] + 0; den = p[2] + 0 }
      if (req < 50 || den == 0) { skipping = 1; next }
      valid++
      if (valid <= warm) { skipping = 1; next }
      skipping = 0
      add("requests_per_cycle", req); add("proxies_ok_pct", 100 * ok / den)
      if (match($0, /\([0-9.]+ sent\/s, [0-9.]+ req\/s\)/)) { s = substr($0, RSTART + 1, RLENGTH - 2); split(s, q, " "); add("sent_per_s", q[1]); add("req_per_s", q[3]) }
      next
    }
    skipping { next }
    /event loop lag: max=/ { if (match($0, /max=[0-9.]+/)) add("loop_lag_s", substr($0, RSTART + 4, RLENGTH - 4)) }
    /traffic \(decoded\)/ { if (match($0, /[0-9.]+ MB\/s/)) add("decoded_MB_per_s", substr($0, RSTART, RLENGTH - 5)) }
    /blocked\/bad pages/ { v = 0; if (match($0, /[0-9]+x 401_gql/)) v = substr($0, RSTART, RLENGTH - 8) + 0; add("401_gql_per_cycle", v)
                           w = 0; if (match($0, /[0-9]+x 429_[a-z]+/)) w = substr($0, RSTART, RLENGTH) + 0; add("429_per_cycle", w) }
    END {
      printf "cycles_counted %d\n", (valid > warm ? valid - warm : 0)
      for (k in sum) printf "%s %.2f\n", k, sum[k] / cnt[k]
      if ("loop_lag_s" in mx) printf "loop_lag_max_s %.2f\n", mx["loop_lag_s"]
    }'
}

# ---------------------------------------------------------------------------------------------------------------------------
log "branch $BRANCH @ ${SHA:0:8}; $SHARDS process(es) x $CPUS_EACH cores; report: $REPORT"
BASE_C="$(service_container parser)"
if [ -n "$BASE_C" ]; then keylines "$BASE_C" 20m > "$WORK/before_lines.txt"; else : > "$WORK/before_lines.txt"; fi
stats 0 < "$WORK/before_lines.txt" > "$WORK/before.kv"
HOSTINFO="$(nproc) cpus, load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null), $(free -m 2>/dev/null | awk '/Mem:/ {print $7" MB available"}')"

update_copy "$SHA"
log "$DEST is at ${SHA:0:8}"
HOT_EACH=$(( HOT_MIN / SHARDS ))
for kv in "http_concurrency $CONC" "http_concurrency_min $CONC_MIN" "http_concurrency_max $CONC_MAX" "max_requests_per_second $RPS" \
          "target_rate_per_second $SEND_RATE" "vpn_keep $VPN_KEEP" "vpn_candidates $VPN_CANDIDATES" "budget_hot_min $HOT_EACH" \
          "autotune_ok_backoff 0.60" "autotune_ok_raise 0.70"; do
  set -- $kv; set_key "$DEST/$CFG" "$1" "$2"
done
if [ "$SHARDS" = "1" ]; then
  set_env PARSER_SHARD ""; set_env PARSER2_SHARD ""; set_env PARSER3_SHARD ""
else
  set_env PARSER_SHARD "0/$SHARDS"; set_env PARSER2_SHARD "1/$SHARDS"
  [ "$SHARDS" = "3" ] && set_env PARSER3_SHARD "2/3"
fi
[ "$AUDIT" = "1" ] && set_env SENT_IDS_FILE /app/debug/sent_ids.txt   # every process writes the ids the collector confirmed
set_env PARSER_CPUS "$CPUS_EACH"; set_env PARSER2_CPUS "$CPUS_EACH"; set_env PARSER3_CPUS "$CPUS_EACH"

COMPOSE=(docker compose -p "$NAME" --profile p2 --profile p3 -f docker-compose.yml -f docker-compose.home.yml)
SERVICES=(parser); [ "$SHARDS" -ge 2 ] && SERVICES+=(parser2); [ "$SHARDS" -ge 3 ] && SERVICES+=(parser3)
if [ "$DRY_RUN" != "1" ]; then
  log "stopping the second copy's processes to copy the state"
  ( cd "$DEST" && "${COMPOSE[@]}" stop parser parser2 parser3 < /dev/null >/dev/null 2>&1 ) || true
fi
if [ "$SHARDS" -ge 2 ]; then
  for extra in 2 $([ "$SHARDS" = "3" ] && echo 3); do
    mkdir -p "$DEST/data$extra" "$DEST/debug$extra"
    if [ -z "$(ls -A "$DEST/data$extra" 2>/dev/null)" ]; then
      # every shard loads only the usernames it owns from these files, so the full state can be given to each
      for f in targets_state.json hot_posts.json seen_cache.json user_ids.json budget.json; do
        [ -f "$DEST/data/$f" ] && cp -p "$DEST/data/$f" "$DEST/data$extra/$f"
      done
      log "state copied into data$extra/"
    else
      log "data$extra/ already has a state: kept"
    fi
  done
fi
T_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
if [ "$DRY_RUN" = "1" ]; then
  log "DRY_RUN: cd $DEST && ${COMPOSE[*]} up -d --build ${SERVICES[*]}"
else
  ( cd "$DEST" && "${COMPOSE[@]}" up -d --build "${SERVICES[@]}" < /dev/null ) || die "docker compose up failed"
  if [ "$SHARDS" = "1" ]; then ( cd "$DEST" && "${COMPOSE[@]}" stop parser2 parser3 < /dev/null >/dev/null 2>&1 ) || true; fi
fi

ID1="" ID2="" ID3=""; T_MEAS="$(date +%s)"
if [ "$DRY_RUN" != "1" ]; then
  ID1="$(service_container parser)"
  [ "$SHARDS" -ge 2 ] && ID2="$(service_container parser2)"
  [ "$SHARDS" -ge 3 ] && ID3="$(service_container parser3)"
  log "waiting for the first cycle of every process (max ${STARTUP_MAX_MIN} min)"
  waited=0; A_START="$(date +%s)"
  while [ "$waited" -lt $((STARTUP_MAX_MIN * 60)) ]; do
    ready=1
    for id in $ID1 $ID2 $ID3; do
      # ready = a real cycle (100+ requests), not an idle one while the exits are still being tested
      if [ -s "$WORK/ready_$id" ] || [ "$(docker logs --since "$T_START" "$id" 2>&1 | grep -cE 'http cycle:.*requests=[0-9]{3,}' || true)" -ge 1 ]; then
        [ -s "$WORK/ready_$id" ] || echo $(( $(date +%s) - A_START )) > "$WORK/ready_$id"
      else ready=0; fi
    done
    [ "$ready" = "1" ] && break
    sleep "$POLL_S"; waited=$((waited + POLL_S))
  done
  T_MEAS="$(date +%s)"
  log "measuring for ${MEASURE_MIN} min (the first ${WARM_CYCLES} real cycles of each process are not counted)"
  t=0
  while [ "$t" -lt "$MEASURE_MIN" ]; do
    sleep 60; t=$((t + 1))
    if [ $((t % 5)) -eq 0 ]; then
      line="$(for id in $ID1 $ID2 $ID3; do docker logs --since 15m "$id" 2>&1 | grep 'http cycle' | tail -1 | sed -E 's/.*\(([0-9.]+ sent\/s, [0-9.]+ req\/s)\)$/\1/' | cut -c1-40; done | tr '\n' '|')"
      log "[$t/$MEASURE_MIN min] per process: ${line:-no cycle yet}"
    fi
  done
fi

# --- report ---
i=0; COLS=""
for id in $ID1 $ID2 $ID3; do
  i=$((i + 1)); keylines "$id" "$T_START" > "$WORK/p${i}_lines.txt"; stats "$WARM_CYCLES" < "$WORK/p${i}_lines.txt" > "$WORK/p${i}.kv"; COLS="$COLS p${i}"
done
{
  echo "SCALE REPORT $(date '+%Y-%m-%d %H:%M:%S %Z')   host: $HOSTINFO"
  echo "branch $BRANCH @ ${SHA:0:8}; $SHARDS process(es) x ${CPUS_EACH} cores; per process: concurrency $CONC_MIN..$CONC_MAX, exits $VPN_KEEP, send rate cap $SEND_RATE/s; measured ${MEASURE_MIN} min"
  echo "before = the single second container's last 20 min; p1..p$i = the processes (shards 0..$((i - 1))/$SHARDS); TOTAL = sum (rates, traffic, per-cycle counts) or mean"
  echo
  awk -v cols="$COLS" 'BEGIN { n = split(cols, c, " ") }
       { f = FILENAME; sub(/.*\//, "", f); sub(/\.kv$/, "", f); v[f, $1] = $2; keys[$1] = 1 }
       END {
         split("cycles_counted sent_per_s req_per_s requests_per_cycle proxies_ok_pct decoded_MB_per_s loop_lag_s loop_lag_max_s 401_gql_per_cycle 429_per_cycle", order, " ")
         split("cycles_counted sent_per_s req_per_s requests_per_cycle decoded_MB_per_s 401_gql_per_cycle 429_per_cycle", summed, " ")
         for (i in summed) isum[summed[i]] = 1
         printf "%-22s %9s", "metric", "before"; for (j = 1; j <= n; j++) printf " %9s", c[j]; printf " %9s\n", "TOTAL"
         for (i = 1; i in order; i++) { k = order[i]; if (!(k in keys)) continue
           printf "%-22s %9s", k, (("before", k) in v ? v["before", k] : "-")
           t = 0; m = 0; mx = 0
           for (j = 1; j <= n; j++) { x = ((c[j], k) in v) ? v[c[j], k] : "-"; printf " %9s", x; if (x != "-") { t += x; m++; if (x + 0 > mx) mx = x + 0 } }
           if (k == "loop_lag_max_s") printf " %9.2f\n", mx; else if (k in isum) printf " %9.2f\n", t; else printf " %9.2f\n", (m ? t / m : 0)
         } }' "$WORK/before.kv" $(for p in $COLS; do echo "$WORK/$p.kv"; done)
  echo
  echo "== shard check (SHARDS=$SHARDS): every process must keep only the names of its own shard (state names owned by its shard = ~100%), and the cycles must have been real ones"
  n=0
  for id in $ID1 $ID2 $ID3; do
    n=$((n + 1))
    env_shard="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$id" 2>/dev/null | grep -E '^PARSER_SHARD=' | head -1)"
    owned="$(owned_pct "$id")"
    known="$(grep 'http cycle' "$WORK/p${n}_lines.txt" | tail -1 | grep -o 'known=[0-9]*' || true)"
    echo "  process $n (${id:0:12}): ${env_shard:-PARSER_SHARD= (empty)}; state names owned by its shard: ${owned}%; last cycle $known; first real cycle after $(cat "$WORK/ready_$id" 2>/dev/null || echo '?') s"
    if [ "$SHARDS" -ge 2 ]; then
      if [ "$owned" = "n/a" ]; then echo "  WARNING: process $n has no working shard: it fetches the same targets as the others (the totals below count the same items more than once)"
      elif [ "$owned" -lt 95 ]; then echo "  WARNING: process $n keeps names of other shards (only $owned% are its own): the sharding is not active"; fi
    fi
  done
  if [ "$AUDIT" = "1" ]; then
    echo
    echo "== different items sent (from the ids every process wrote), window since the measurement began: $(( $(date +%s) - T_MEAS )) s"
    files=(); for d in debug debug2 debug3; do [ -f "$DEST/$d/sent_ids.txt" ] && files+=("$DEST/$d/sent_ids.txt"); done
    if [ ${#files[@]} -gt 0 ]; then
      win=$(( $(date +%s) - T_MEAS )); [ "$win" -gt 0 ] || win=1
      tot=0
      for f in "${files[@]}"; do c="$(awk -F'\t' -v t="$T_MEAS" '$1 >= t' "$f" | wc -l)"; echo "  $(basename "$(dirname "$f")"): $c items confirmed"; tot=$((tot + c)); done
      uniq_n="$(cat "${files[@]}" | awk -F'\t' -v t="$T_MEAS" '$1 >= t { print $2 }' | sort -u | wc -l)"
      echo "  all processes: $tot confirmed, $uniq_n DIFFERENT, $((tot - uniq_n)) sent by more than one process"
      awk -v u="$uniq_n" -v t="$tot" -v w="$win" 'BEGIN { printf "  => %.1f different items per second (%.1f per second if repeats are counted)\n", u / w, t / w }'
    else
      echo "  no sent_ids.txt files (the processes were started before AUDIT was on?)"
    fi
  fi
  echo
  echo "== CPU / memory of every container (3 samples), host load"
  for id in $ID1 $ID2 $ID3; do
    echo "container ${id:0:12}:"
    for s in 1 2 3; do docker stats --no-stream --format '  cpu={{.CPUPerc}} mem={{.MemUsage}}' "$id" 2>&1; [ "$s" -lt 3 ] && sleep 3; done
  done
  echo "host: $(nproc) cpus, load $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)"
  load1="$(cut -d' ' -f1 /proc/loadavg 2>/dev/null)"
  awk -v l="${load1:-0}" -v c="$(nproc)" 'BEGIN { if (l > 1.5 * c) printf "  WARNING: the host is oversubscribed (load %.1f on %d cpus): the containers cannot get the cores they were given, the numbers are lower than the hardware would give\n", l, c }'
  echo
  echo "== last key log lines of process 1 and the others' last cycle"
  tail -n 8 "$WORK/p1_lines.txt" 2>/dev/null
  for p in $COLS; do [ "$p" = "p1" ] && continue; grep 'http cycle' "$WORK/${p}_lines.txt" | tail -1 | cut -c1-330; done
} 2>&1 | redact | tee "$REPORT"
echo
echo "== saved to $REPORT. Paste everything from the SCALE REPORT line. The processes keep running; SHARDS=1 with the same command goes back to one."
