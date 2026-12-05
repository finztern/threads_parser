#!/usr/bin/env bash
# Where do the data blocks lie on real pages, and what would stopping the download early save? Run from the project root of the RUNNING parser:
#   git fetch origin proxy-quality-scoring && git show origin/proxy-quality-scoring:scripts/probe_pages.sh | bash -s
# Fetches about 16 post pages and 16 Replies-tab pages (1 MB each) through the nodes the parser uses; takes a minute or two. Settings: BRANCH,
# NODES (6), PROBE_ARGS="--pages 16".
set -uo pipefail
BRANCH="${BRANCH:-proxy-quality-scoring}"
git -C "$PWD" fetch -q origin "$BRANCH" || { echo "ERROR: git fetch failed" >&2; exit 1; }
git -C "$PWD" show "origin/$BRANCH:scripts/probe_tab.sh" | PROBE_PY=probe_pages.py BRANCH="$BRANCH" bash -s
