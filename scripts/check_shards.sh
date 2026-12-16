#!/usr/bin/env bash
# Is the sharding really active in every parser process? (each shard must own only its part of the usernames)
#   git fetch origin proxy-quality-scoring && git show origin/proxy-quality-scoring:scripts/check_shards.sh | bash -s
# Looks at the running containers, changes nothing. For each process it asks the process's own environment and the code's own ownership rule
# (scraper.shard.make_owner) about the names in its state file: a sharded process keeps only names it owns (all of them), an unsharded one keeps
# everybody's. Also: the first line of its log (to tell "the start-up line is gone because the log rotated" from "it never appeared"),
# the size of the log, and the overlap of the targets of the processes. Settings: NAME=threads_parser_new
set -uo pipefail
NAME="${NAME:-threads_parser_new}"
command -v docker >/dev/null || { echo "ERROR: docker not found" >&2; exit 1; }
IDS=()
for svc in parser parser2 parser3; do
  id="$(docker ps -q --filter "label=com.docker.compose.service=$svc" --filter "label=com.docker.compose.project=$NAME" | head -1)"
  [ -n "$id" ] && IDS+=("$svc:$id")
done
[ ${#IDS[@]} -gt 0 ] || { echo "ERROR: no running parser container of project $NAME" >&2; exit 1; }
PROJ="$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' "${IDS[0]#*:}")"
echo "SHARD CHECK $(date '+%Y-%m-%d %H:%M:%S %Z')  project $NAME in $PROJ"

for entry in "${IDS[@]}"; do
  svc="${entry%%:*}"; id="${entry#*:}"
  echo
  echo "== $svc (${id:0:12}), started $(docker inspect -f '{{.State.StartedAt}}' "$id"), restarts: $(docker inspect -f '{{.RestartCount}}' "$id")"
  echo "  container env PARSER_SHARD='$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$id" | grep -E '^PARSER_SHARD=' | cut -d= -f2-)'"
  log="$(docker logs "$id" 2>&1)"
  echo "  log: $(printf '%s\n' "$log" | wc -l) lines, first: $(printf '%s\n' "$log" | head -1 | cut -c1-110)"
  echo "  log lines about shards: $(printf '%s\n' "$log" | grep -c -i 'shard' || true) ($(printf '%s\n' "$log" | grep -i 'shard' | head -1 | cut -c1-120))"
  echo "  last cycle: $(printf '%s\n' "$log" | grep 'http cycle' | tail -1 | grep -o 'known=[0-9]* (+[0-9]* new)\|([0-9.]* sent/s, [0-9.]* req/s)' | tr '\n' ' ')"
  docker exec -i "$id" python3 - <<'PY' 2>&1 | sed 's/^/  /'
import json, os, sys
sys.path.insert(0, os.getenv("APP_CODE", os.getenv("APP_DIR", "/app")))
from scraper.shard import make_owner
spec = os.getenv("PARSER_SHARD", "")
owner = make_owner(spec)
print(f"the process's own PARSER_SHARD: {spec!r} -> the code treats it as {'a shard' if owner else 'NO sharding (owns everything)'}")
base = os.getenv("APP_DIR", "/app") + "/data/"
def frac(names):
    names = list(names)
    if not names or owner is None:
        return f"{len(names)} names"
    own = sum(1 for n in names if owner(n))
    return f"{len(names)} names, {own} ({100 * own / len(names):.0f}%) owned by this shard"
try:
    print("targets_state.json:", frac(json.load(open(base + "targets_state.json")).get("targets", {})))
except Exception as exc:
    print("targets_state.json:", repr(exc))
try:
    posts = json.load(open(base + "hot_posts.json")).get("posts", {})
    print("hot_posts.json (by author):", frac(v[0] for v in posts.values() if v))
except Exception as exc:
    print("hot_posts.json:", repr(exc))
PY
done

if command -v python3 >/dev/null && [ ${#IDS[@]} -ge 2 ]; then
  echo
  echo "== overlap of the targets of the processes (state files on disk)"
  python3 - "$PROJ" <<'PY'
import json, os, sys
root = sys.argv[1]
sets = {}
for d in ("data", "data2", "data3"):
    try:
        sets[d] = set(json.load(open(os.path.join(root, d, "targets_state.json"))).get("targets", {}))
    except Exception:
        pass
keys = list(sets)
for i in range(len(keys)):
    for j in range(i + 1, len(keys)):
        a, b = sets[keys[i]], sets[keys[j]]
        print(f"  {keys[i]} {len(a)} names, {keys[j]} {len(b)} names, in BOTH: {len(a & b)} ({100 * len(a & b) / max(1, min(len(a), len(b))):.0f}% of the smaller)")
print("  (working shards: almost nothing in both)")
PY
fi
echo
echo "== reading: 'owned by this shard' near 100% and nothing in both = sharding works. Near 50% / a large overlap = every process still tracks all names"
echo "   (they fetch the same profiles and posts, and what they 'send' is partly the same items). A log without the shard line and with a recent first line = the log rotated."
