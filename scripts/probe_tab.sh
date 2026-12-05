#!/usr/bin/env bash
# Compare the Replies-tab GraphQL query variants on real usernames, INSIDE a running parser container (the second one, or
# else the one of this directory), so the requests go through the same local sing-box nodes as the parser, with the latest code of the branch copied into /tmp/probe there
# (no rebuild, nothing in your project directories is changed). Run from the project root of the RUNNING parser:
#   git fetch origin proxy-quality-scoring
#   git show origin/proxy-quality-scoring:scripts/probe_tab.sh | bash -s [@user ...]
# Without names it takes the "hidden e.g. @..." names from the log of the second container (last 72 h) plus 4 random users
# of user_ids.json as a control. Settings: BRANCH, NAME (default threads_parser_new), NODES (default 8; 0 = straight from
# this machine), LOG_WINDOW (default 72h), PROBE_IN=old (run in the old container of this directory: it has no user_ids.json,
# so the userID of each name is fetched from its HTML page through the nodes, and the names must be given).
set -uo pipefail
BRANCH="${BRANCH:-proxy-quality-scoring}"
NAME="${NAME:-threads_parser_new}"
SRC="$PWD"
DEST="$(dirname "$SRC")/$NAME"
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
command -v docker >/dev/null || die "docker not found"
[ -f "$SRC/docker-compose.yml" ] || die "run this from the project root (docker-compose.yml not found in $SRC)"
git -C "$SRC" fetch -q origin "$BRANCH" || die "git fetch failed"

TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
git -C "$SRC" archive "origin/$BRANCH" scraper scripts | tar -x -C "$TMP" || die "could not export origin/$BRANCH"

if [ "${PROBE_IN:-new}" = "old" ]; then
  FILTER=(--filter "label=com.docker.compose.project.working_dir=$SRC")   # the running parser of this directory
else
  FILTER=(--filter "label=com.docker.compose.project=$NAME")
fi
# Where to run: the second container if it is running, otherwise the parser of this directory (both have local sing-box nodes).
CID="$(docker ps -q --filter "label=com.docker.compose.project=$NAME" --filter "label=com.docker.compose.service=parser" | head -1)"
WHERE="the second container ($NAME)"
if [ -z "$CID" ]; then
  CID="$(docker ps -q --filter "label=com.docker.compose.project.working_dir=$SRC" --filter "label=com.docker.compose.service=parser" | head -1)"
  WHERE="the running parser of $SRC (the second container is not running)"
fi
[ -n "$CID" ] || die "no running parser container found (neither the second one nor the one of $SRC)"
echo "running the probe inside: $WHERE"

# PROBE_PY=probe_pages.py (see probe_pages.sh): another script of this directory, run in the same container with its own arguments.
if [ -n "${PROBE_PY:-}" ]; then
  docker exec "$CID" rm -rf /tmp/probe >/dev/null 2>&1 || true
  docker cp "$TMP" "$CID:/tmp/probe" >/dev/null || die "could not copy the code into the container"
  trap 'docker exec "$CID" rm -rf /tmp/probe >/dev/null 2>&1; rm -rf "$TMP"' EXIT
  docker exec -w /app "$CID" python3 "/tmp/probe/scripts/$PROBE_PY" --nodes "${NODES:-6}" --hot-file /app/data/hot_posts.json --state /app/data/targets_state.json ${PROBE_ARGS:-} </dev/null
  exit $?
fi

# Names from the log of the second container (a stopped one keeps its log), unless given as arguments.
USERS=("$@")
if [ ${#USERS[@]} -eq 0 ]; then
  LOGCID="$(docker ps -aq --filter "label=com.docker.compose.project=$NAME" --filter "label=com.docker.compose.service=parser" | head -1)"
  [ -n "$LOGCID" ] || LOGCID="$CID"
  mapfile -t USERS < <(docker logs --since "${LOG_WINDOW:-72h}" "$LOGCID" 2>&1 | grep -o 'hidden e\.g\. .*' | grep -o '@[A-Za-z0-9._]\+' | sort -u | head -12)
fi
echo "users from the log / arguments: ${#USERS[@]}  (+4 random users of user_ids.json as a control)"

docker exec "$CID" rm -rf /tmp/probe >/dev/null 2>&1 || true
docker cp "$TMP" "$CID:/tmp/probe" >/dev/null || die "could not copy the code into the container"
trap 'docker exec "$CID" rm -rf /tmp/probe >/dev/null 2>&1; rm -rf "$TMP"' EXIT

# userIDs: the file of the second container's directory (it is on disk even when the container is stopped), else of this one.
IDS_ARG=(--ids-file /nonexistent)
for f in "$DEST/data/user_ids.json" "$SRC/data/user_ids.json"; do
  if [ -f "$f" ]; then
    docker cp "$f" "$CID:/tmp/probe/user_ids.json" >/dev/null && IDS_ARG=(--ids-file /tmp/probe/user_ids.json) && echo "userIDs from $f"
    break
  fi
done
[ "${IDS_ARG[1]}" = "/nonexistent" ] && echo "no user_ids.json found: userIDs will be taken from the HTML Replies page through the nodes (slower)"

EXTRA=()
[ "${SURVEY:-0}" = "1" ] && EXTRA=(--survey --geo --max-users "${MAX_USERS:-8}")
docker exec -w /app "$CID" python3 /tmp/probe/scripts/probe_tab.py --random 4 --nodes "${NODES:-8}" "${EXTRA[@]}" "${IDS_ARG[@]}" "${USERS[@]}" </dev/null
