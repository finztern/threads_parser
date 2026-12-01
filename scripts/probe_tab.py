#!/usr/bin/env python3
"""Compare the Replies-tab GraphQL query variants on real usernames (run it through scripts/probe_tab.sh).

For every user: the HTML Replies page first (what the parser falls back to; it also gives the numeric userID), then the
GraphQL query in every variant (scraper/threads_graphql.py TAB_VARIANTS):
  ok(N)  - N replies came back        hidden - the answer "cannot see user"        failed - anything else
The requests go straight from this machine (no VPN node), a handful per user. Nothing secret is printed.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scraper.http_client import ThreadsHttpClient  # noqa: E402
from scraper.proxies import DirectPool  # noqa: E402
from scraper.threads_graphql import TAB_VARIANTS  # noqa: E402


async def probe(names: list[str], first: int = 5, pause: float = 1.0, client: ThreadsHttpClient | None = None) -> list[dict]:
    client = client or ThreadsHttpClient(DirectPool(), timeout=25.0, attempts=2, parse_workers=None)
    client._tab_gql = False  # the HTML fetch below must not go through GraphQL itself
    rows = []
    for name in names:
        label, posts = await client.fetch_user_replies(name)
        have_id = bool(client._user_ids.get(name.lower()))
        row: dict = {"user": "@" + name, "html": f"{label}({len(posts)})"}
        for variant in TAB_VARIANTS:
            if not have_id:
                row[variant] = "no-id"
                continue
            client.set_tab_variant(variant)  # also forgets "hidden" from the previous variant
            client._tab_first = first
            hidden_before = client.stats["gql_tab_no_user"]
            glabel, gposts = await client.fetch_user_replies_gql(name)
            if glabel == "ok":
                row[variant] = f"ok({len(gposts)})"
            elif client.stats["gql_tab_no_user"] > hidden_before:
                row[variant] = "hidden"
            else:
                row[variant] = "failed"
            await asyncio.sleep(pause)
        rows.append(row)
    return rows


def render(rows: list[dict]) -> str:
    cols = ["user", "html", *TAB_VARIANTS]
    width = {c: max(len(c), *(len(str(r.get(c, ""))) for r in rows)) for c in cols} if rows else {c: len(c) for c in cols}
    lines = ["  ".join(c.ljust(width[c]) for c in cols), "  ".join("-" * width[c] for c in cols)]
    lines += ["  ".join(str(r.get(c, "")).ljust(width[c]) for c in cols) for r in rows]
    stuck = [r for r in rows if r.get("ours") == "hidden"]
    lines.append("")
    lines.append(f"users {len(rows)}; hidden with 'ours': {len(stuck)}")
    for variant in TAB_VARIANTS[1:]:
        fixed = sum(1 for r in stuck if str(r.get(variant, "")).startswith("ok"))
        lines.append(f"  '{variant}' returned replies for {fixed} of those {len(stuck)}")
    broke = {v: sum(1 for r in rows if str(r.get("ours", "")).startswith("ok") and r.get(v) in ("hidden", "failed")) for v in TAB_VARIANTS[1:]}
    lines.append("  users that work with 'ours' but not with: " + ", ".join(f"'{v}' {n}" for v, n in broke.items()))
    return "\n".join(lines)


def pick_random(state_file: str, count: int) -> list[str]:
    try:
        targets = json.loads(open(state_file, "rb").read()).get("targets", {})
    except (OSError, ValueError):
        return []
    names = list(targets)
    return random.sample(names, min(count, len(names)))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("users", nargs="*", help="usernames, with or without @")
    parser.add_argument("--random", type=int, default=0, help="add this many random users from --state")
    parser.add_argument("--state", default="data/targets_state.json")
    parser.add_argument("--first", type=int, default=5, help="replies asked per query (the parser uses graphql_tab_first)")
    parser.add_argument("--pause", type=float, default=1.0, help="seconds between queries")
    args = parser.parse_args()
    names = list(dict.fromkeys(u.lstrip("@") for u in args.users if u.strip("@")))
    names += [n for n in pick_random(args.state, args.random) if n not in names]
    if not names:
        sys.exit("no usernames (give some, or --random N with --state)")
    print(render(asyncio.run(probe(names, args.first, args.pause))))


if __name__ == "__main__":
    main()
