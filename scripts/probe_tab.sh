#!/usr/bin/env bash
# Compare the Replies-tab GraphQL query variants on real usernames, inside the parser image, with the latest code of the
# branch (no rebuild, nothing in your project directories is changed). Run from the project root of the RUNNING parser:
#   git fetch origin proxy-quality-scoring
#   git show origin/proxy-quality-scoring:scripts/probe_tab.sh | bash -s [@user ...]
# Without names it takes the "hidden e.g. @..." names from the log of the second container plus 4 random targets.
# The requests go straight from this machine (not through a VPN node). Settings: BRANCH, NAME (default threads_parser_new).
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

IMAGE="$(docker images --format '{{.Repository}}:{{.Tag}}' | grep -E "^${NAME}-parser:" | head -1)"
[ -n "$IMAGE" ] || die "image ${NAME}-parser not found (start the second container first)"

USERS=("$@")
if [ ${#USERS[@]} -eq 0 ]; then
  CID="$(docker ps -q --filter "label=com.docker.compose.project=$NAME" --filter "label=com.docker.compose.service=parser" | head -1)"
  if [ -n "$CID" ]; then
    mapfile -t USERS < <(docker logs --since 120m "$CID" 2>&1 | grep -o 'hidden e\.g\. .*' | grep -o '@[A-Za-z0-9._]\+' | sort -u | head -12)
  fi
fi
echo "users from the log / arguments: ${#USERS[@]}  (+4 random targets as a control)"
docker run --rm --network host \
  -v "$TMP/scraper:/app/scraper:ro" -v "$TMP/scripts:/app/scripts:ro" -v "$DEST/data:/app/data:ro" \
  "$IMAGE" python3 /app/scripts/probe_tab.py --random 4 --state /app/data/targets_state.json "${USERS[@]}" </dev/null
