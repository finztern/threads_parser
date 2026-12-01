#!/usr/bin/env python3
"""Compare the Replies-tab GraphQL query variants on real usernames (run it through scripts/probe_tab.sh).

Per user: the GraphQL query in every variant (scraper/threads_graphql.py TAB_VARIANTS):
  ok(N)  - N replies came back        hidden - the answer "cannot see user"        failed - anything else
  no-id  - the numeric userID is unknown (not in user_ids.json and the HTML Replies page could not be fetched)
The requests go through the local sing-box nodes of the running parser (the same exits the parser uses), a handful per user.
Nothing secret is printed.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scraper.http_client import ThreadsHttpClient  # noqa: E402
from scraper.mixed_pool import MixedPool  # noqa: E402
from scraper.proxies import DirectPool, ProxyPool  # noqa: E402
from scraper.threads_graphql import TAB_VARIANTS  # noqa: E402


def parse_listeners(tcp_table: str, inodes: set[str]) -> list[int]:
    """Loopback ports in LISTEN state (/proc/net/tcp text) whose socket inode is in `inodes`."""
    ports = []
    for line in tcp_table.splitlines()[1:]:
        fields = line.split()
        if len(fields) < 10:
            continue
        address, state, inode = fields[1], fields[3], fields[9]
        host, _, port = address.partition(":")
        if state == "0A" and host == "0100007F" and inode in inodes:
            ports.append(int(port, 16))
    return sorted(set(ports))


def singbox_ports() -> list[int]:
    """SOCKS ports of the sing-box processes of this container (read from /proc, no credentials are touched)."""
    inodes: set[str] = set()
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if Path(f"/proc/{pid}/comm").read_text().strip() != "sing-box":
                continue
            if b"sb_check_" in Path(f"/proc/{pid}/cmdline").read_bytes():
                continue  # the short-lived instance that tests the ~200 candidates; its ports are gone minutes later
            for fd in os.listdir(f"/proc/{pid}/fd"):
                try:
                    link = os.readlink(f"/proc/{pid}/fd/{fd}")
                except OSError:
                    continue
                if link.startswith("socket:["):
                    inodes.add(link[8:-1])
        except OSError:
            continue
    try:
        return parse_listeners(Path("/proc/net/tcp").read_text(), inodes)
    except OSError:
        return []


def load_ids(path: str) -> dict[str, str]:
    try:
        data = json.loads(Path(path).read_bytes())
    except (OSError, ValueError):
        return {}
    return {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}


def fmt(counts: Counter) -> str:
    parts = [f"{name}{counts[key]}" for key, name in (("ok", "ok"), ("hid", "hidden"), ("fail", "fail")) if counts[key]]
    return " ".join(parts) or "-"


async def probe(
    names: list[str], first: int = 5, pause: float = 1.5, client: ThreadsHttpClient | None = None, ids: dict | None = None, trials: int = 2
) -> list[dict]:
    """Per user and variant `trials` queries through different exits. A 401 (the GraphQL rate limit of one exit) blocks
    that exit for the client, so the blocks are cleared before every query to keep one failure from sinking the rest."""
    client = client or ThreadsHttpClient(DirectPool(), timeout=25.0, attempts=3, parse_workers=None)
    client._tab_gql = False  # the HTML fetch below must not go through GraphQL itself
    ids = ids or {}
    rows = []
    for name in names:
        key = name.lower()
        if key in ids:
            client._user_ids[key] = ids[key]
            html = "id from file"
        else:
            label, posts = await client.fetch_user_replies(name)  # the page the parser falls back to; it gives the userID
            html = f"{label}({len(posts)})"
        row: dict = {"user": "@" + name, "id_from": html, "counts": {}}
        for variant in TAB_VARIANTS:
            counts: Counter = Counter()
            if not client._user_ids.get(key):
                row[variant] = "no-id"
                row["counts"][variant] = counts
                continue
            client.set_tab_variant(variant)  # also forgets "hidden" from the previous variant
            client._tab_first = first
            for _ in range(trials):
                getattr(client, "_gql_block", {}).clear()
                getattr(client, "_gql_tab_skip", {}).clear()
                hidden_before = client.stats["gql_tab_no_user"]
                glabel, _gposts = await client.fetch_user_replies_gql(name)
                if glabel == "ok":
                    counts["ok"] += 1
                elif client.stats["gql_tab_no_user"] > hidden_before:
                    counts["hid"] += 1
                else:
                    counts["fail"] += 1
                await asyncio.sleep(pause)
            row[variant] = fmt(counts)
            row["counts"][variant] = counts
        rows.append(row)
    return rows


def render(rows: list[dict], client: ThreadsHttpClient | None = None) -> str:
    cols = ["user", "id_from", *TAB_VARIANTS]
    width = {c: max(len(c), *(len(str(r.get(c, ""))) for r in rows)) for c in cols} if rows else {c: len(c) for c in cols}
    lines = ["  ".join(c.ljust(width[c]) for c in cols), "  ".join("-" * width[c] for c in cols)]
    lines += ["  ".join(str(r.get(c, "")).ljust(width[c]) for c in cols) for r in rows]
    cnt = lambda r, v: r.get("counts", {}).get(v, Counter())  # noqa: E731
    stuck = [r for r in rows if cnt(r, "ours")["hid"] and not cnt(r, "ours")["ok"]]
    lines.append("")
    lines.append("totals over all queries (ok / hidden / fail):")
    for variant in TAB_VARIANTS:
        total = sum((cnt(r, variant) for r in rows), Counter())
        lines.append(f"  {variant:6s} {total['ok']:3d} / {total['hid']:3d} / {total['fail']:3d}")
    lines.append(f"users {len(rows)}; hidden with 'ours' (and never ok): {len(stuck)}")
    for variant in TAB_VARIANTS[1:]:
        fixed = sum(1 for r in stuck if cnt(r, variant)["ok"])
        lines.append(f"  '{variant}' returned replies for {fixed} of those {len(stuck)}")
    broke = {
        v: sum(1 for r in rows if cnt(r, "ours")["ok"] and not cnt(r, v)["ok"] and (cnt(r, v)["hid"] or cnt(r, v)["fail"]))
        for v in TAB_VARIANTS[1:]
    }
    lines.append("  users that work with 'ours' but never with: " + ", ".join(f"'{v}' {n}" for v, n in broke.items()))
    failed = sum(cnt(r, v)["fail"] for r in rows for v in TAB_VARIANTS)
    if client is not None and (failed or any(r.get("ours") == "no-id" for r in rows)):
        lines.append("")
        lines.append("why requests failed (status / transport error, counted):")
        for kind, count in client.status_kinds.most_common(6):
            lines.append(f"  status {kind}: {count}")
        for kind, count in client.error_kinds.most_common(4):
            lines.append(f"  error {kind}: {count}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("users", nargs="*", help="usernames, with or without @")
    parser.add_argument("--ids-file", default="data/user_ids.json", help="username -> userID file of the parser")
    parser.add_argument("--random", type=int, default=0, help="add this many random users from the ids file (controls)")
    parser.add_argument("--nodes", type=int, default=8, help="use this many local sing-box nodes (0 = straight from this machine)")
    parser.add_argument("--first", type=int, default=5, help="replies asked per query (the parser uses graphql_tab_first)")
    parser.add_argument("--pause", type=float, default=1.5, help="seconds between queries (a GraphQL rate limit per exit answers 401)")
    parser.add_argument("--trials", type=int, default=2, help="queries per user and variant (different exits)")
    args = parser.parse_args()

    ids = load_ids(args.ids_file)
    names = list(dict.fromkeys(u.lstrip("@") for u in args.users if u.strip("@")))
    pool_names = [n for n in ids if n not in {x.lower() for x in names}]
    names += random.sample(pool_names, min(args.random, len(pool_names)))
    if not names:
        sys.exit("no usernames (give some, or --random N with a user_ids.json)")

    ports = singbox_ports() if args.nodes > 0 else []
    if ports:
        chosen = random.sample(ports, min(args.nodes, len(ports)))
        pool = MixedPool(None, ProxyPool([f"socks5h://127.0.0.1:{p}" for p in chosen]), 1.0)
        print(f"via {len(chosen)} of {len(ports)} local sing-box nodes; ids from file: {len(ids)} known, {sum(1 for n in names if n.lower() in ids)} of the {len(names)} users")
    else:
        pool = DirectPool()
        print("no local sing-box nodes found: requests go straight from this machine (--nodes 0 asks for that)")
    client = ThreadsHttpClient(pool, timeout=25.0, attempts=3, parse_workers=None)
    rows = asyncio.run(probe(names, args.first, args.pause, client=client, ids=ids, trials=args.trials))
    print(render(rows, client))


if __name__ == "__main__":
    main()
