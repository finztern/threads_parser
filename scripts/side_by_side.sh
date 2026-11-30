#!/usr/bin/env bash
# Start the NEW version of the parser in a second container next to the one that is running, without touching it.
#
# Run it from the directory of the running parser (the one with docker-compose.yml):
#   git fetch origin proxy-quality-scoring
#   git show origin/proxy-quality-scoring:scripts/side_by_side.sh > /tmp/side_by_side.sh
#   bash /tmp/side_by_side.sh
#
# What it does (nothing is written inside the running parser's directory, its container is never stopped):
#   1. fetches the branch and checks it out as a second working copy ../threads_parser_new (git worktree, detached)
#   2. copies your local files there: .env, targets.txt, proxies.txt, vpn/, and config.yaml / config.home.yaml
#      when you changed them (the new copy keeps the repo's version of a file you did not touch)
#   3. copies a snapshot of ./data (known targets, hot posts, seen cache) so the new one does not start cold
#   4. lowers the new container's request cap while both run and shortens the connection-error cooldown (new config only)
#   5. builds and starts it under its own compose project name, so container names, ./data and ./debug do not clash
#      (sing-box takes free local ports from the OS, so two instances on host networking do not collide either)
#
# Settings (environment): BRANCH, NAME (directory and project, default threads_parser_new), RPS (request cap of the
# new one while both run, default 20), PARSER_CPUS (default 1.0), COPY_STATE=0 to start with empty state,
# DRY_RUN=1 to only print the docker command.
set -euo pipefail

BRANCH="${BRANCH:-proxy-quality-scoring}"
NAME="${NAME:-threads_parser_new}"
RPS="${RPS:-20}"
CPUS="${PARSER_CPUS:-1.0}"
COPY_STATE="${COPY_STATE:-1}"
DRY_RUN="${DRY_RUN:-0}"

SRC="$PWD"
DEST="$(dirname "$SRC")/$NAME"

say() { printf '\n== %s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

[ -f "$SRC/docker-compose.yml" ] && [ -f "$SRC/docker-compose.home.yml" ] || die "run this from the parser directory (docker-compose.yml not found in $SRC)"
git -C "$SRC" rev-parse --git-dir >/dev/null 2>&1 || die "$SRC is not a git repository"
if [ "$DRY_RUN" != "1" ]; then
  command -v docker >/dev/null || die "docker not found"
fi

say "1/5 code: $BRANCH -> $DEST"
git -C "$SRC" fetch -q origin "$BRANCH"
SHA="$(git -C "$SRC" rev-parse "origin/$BRANCH")"
if [ -d "$DEST/.git" ] || [ -f "$DEST/.git" ]; then
  git -C "$DEST" checkout -q --detach "$SHA"
  echo "updated existing copy to ${SHA:0:8}"
else
  [ ! -e "$DEST" ] || die "$DEST exists but is not a git working copy"
  git -C "$SRC" worktree add -q --detach "$DEST" "$SHA"
  echo "created copy at ${SHA:0:8}"
fi

say "2/5 local files"
for f in .env targets.txt proxies.txt; do
  if [ -f "$SRC/$f" ]; then cp -a "$SRC/$f" "$DEST/$f"; echo "copied $f"; fi
done
[ -f "$DEST/proxies.txt" ] || : > "$DEST/proxies.txt"   # mounted read-only; Docker would create a directory otherwise
[ -f "$DEST/targets.txt" ] || : > "$DEST/targets.txt"
for f in config.yaml config.home.yaml; do
  if [ -f "$SRC/$f" ] && ! git -C "$SRC" diff --quiet -- "$f"; then
    cp -a "$SRC/$f" "$DEST/$f"; echo "copied your changed $f"
  fi
done
if [ -d "$SRC/vpn" ]; then
  find "$SRC/vpn" -maxdepth 1 -type f ! -name .gitkeep -exec cp -a {} "$DEST/vpn/" \; 2>/dev/null || true
fi
mkdir -p "$DEST/data" "$DEST/debug" "$DEST/vpn" "$DEST/proxy-results"
if ! grep -q '^VPN_SOURCES_EXTRA=.\+' "$DEST/.env" 2>/dev/null; then
  echo "WARNING: VPN_SOURCES_EXTRA is empty or missing in $DEST/.env, the home mode will have no exits"
fi

say "3/5 state snapshot"
if [ "$COPY_STATE" = "1" ] && [ -d "$SRC/data" ] && [ -z "$(ls -A "$DEST/data" 2>/dev/null)" ]; then
  # Files are written atomically (tmp + rename), so copying while the old parser runs is safe.
  find "$SRC/data" -maxdepth 1 -type f ! -name '*.tmp' -exec cp -a {} "$DEST/data/" \;
  echo "copied: $(ls "$DEST/data" | tr '\n' ' ')"
else
  echo "skipped (COPY_STATE=$COPY_STATE or ./data of the new copy is not empty)"
fi

say "4/5 settings of the new copy"
set_key() {  # set_key file key value: replace "key: ..." or append it
  if grep -q "^$2:" "$1"; then sed -i "s|^$2:.*|$2: $3|" "$1"; else printf '%s: %s\n' "$2" "$3" >> "$1"; fi
}
HOME_CFG="$DEST/config.home.yaml"
if [ -f "$HOME_CFG" ]; then
  set_key "$HOME_CFG" max_requests_per_second "$RPS"
  set_key "$HOME_CFG" proxy_error_cooldown_seconds 180
  echo "max_requests_per_second: $RPS, proxy_error_cooldown_seconds: 180 (only in $HOME_CFG)"
else
  echo "WARNING: $HOME_CFG not found, the new container will use config.yaml defaults"
fi

say "5/5 start as compose project '$NAME' (cpus=$CPUS)"
CMD=(docker compose -p "$NAME" -f docker-compose.yml -f docker-compose.home.yml up -d --build parser)
if [ "$DRY_RUN" = "1" ]; then
  echo "DRY_RUN: cd $DEST && PARSER_CPUS=$CPUS ${CMD[*]}"
else
  ( cd "$DEST" && PARSER_CPUS="$CPUS" "${CMD[@]}" </dev/null )
fi

cat <<EOF

Running next to the old one. Useful commands:
  docker compose -p $NAME logs -f parser                          # follow the new one (run in $DEST)
  docker stats --no-stream \$(docker ps -qf name=${NAME}-parser)    # CPU / RAM of the new one
  docker ps --format '{{.Names}}\t{{.Status}}' | grep parser      # both containers

Both share the home line and the CPU, so each runs slower than alone. Compare per-request values (new/MB, CPU per sent
post), not raw req/s. The old and the new one may scrape the same targets: use the real url-check, not the mock collector.

When you are happy: stop the old one ("docker compose stop parser" in $SRC), then in $DEST raise
max_requests_per_second in config.home.yaml back to your value (hot-reloaded) and recreate with the full CPU cap:
  cd $DEST && PARSER_CPUS=1.5 docker compose -p $NAME -f docker-compose.yml -f docker-compose.home.yml up -d parser
To remove the new one:  cd $DEST && docker compose -p $NAME down; git -C $SRC worktree remove --force $DEST
EOF
