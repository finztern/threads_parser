#!/usr/bin/env bash
# Compare the Replies-tab GraphQL query variants on real usernames, INSIDE the running second container (so the requests go
# through the same local sing-box nodes as the parser), with the latest code of the branch copied into /tmp/probe there
# (no rebuild, nothing in your project directories is changed). Run from the project root of the RUNNING parser:
#   git fetch origin proxy-quality-scoring
#   git show origin/proxy-quality-scoring:scripts/probe_tab.sh | bash -s [@user ...]
# Without names it takes the "hidden e.g. @..." names from the log of the second container (last 72 h) plus 4 random users
# of user_ids.json as a control. Settings: BRANCH, NAME (default threads_parser_new), NODES (default 4; 0 = straight from
# this machine), LOG_WINDOW (default 72h).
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

CID="$(docker ps -q --filter "label=com.docker.compose.project=$NAME" --filter "label=com.docker.compose.service=parser" | head -1)"
[ -n "$CID" ] || die "the container of project $NAME is not running"

USERS=("$@")
if [ ${#USERS[@]} -eq 0 ]; then
  mapfile -t USERS < <(docker logs --since "${LOG_WINDOW:-72h}" "$CID" 2>&1 | grep -o 'hidden e\.g\. .*' | grep -o '@[A-Za-z0-9._]\+' | sort -u | head -12)
fi
echo "users from the log / arguments: ${#USERS[@]}  (+4 random users of user_ids.json as a control)"

docker exec "$CID" rm -rf /tmp/probe && true
docker cp "$TMP" "$CID:/tmp/probe" >/dev/null || die "could not copy the code into the container"
trap 'docker exec "$CID" rm -rf /tmp/probe >/dev/null 2>&1; rm -rf "$TMP"' EXIT
docker exec -w /app "$CID" python3 /tmp/probe/scripts/probe_tab.py --random 4 --nodes "${NODES:-4}" --ids-file /app/data/user_ids.json "${USERS[@]}" </dev/null
