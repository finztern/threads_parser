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
from scraper.proxies import DirectPool, ProxyPool, transport_options  # noqa: E402
from scraper.threads_graphql import TAB_VARIANTS  # noqa: E402


def parse_listeners(tcp_table: str, inodes: set[str]) -> dict[int, int]:
    """/proc/net/tcp text -> {loopback LISTEN port whose socket inode is in `inodes`: established connections to it}.
    One sing-box opens a SOCKS port for ALL ~200 candidate nodes, but the parser only uses the best ~60 and keeps live
    connections to exactly those: the connection count tells the nodes in use from the dead ones."""
    rows = []
    for line in tcp_table.splitlines()[1:]:
        fields = line.split()
        if len(fields) >= 10:
            host, _, port = fields[1].partition(":")
            rows.append((host, int(port, 16), fields[3], fields[9]))
    listening = {port for host, port, state, inode in rows if state == "0A" and host == "0100007F" and inode in inodes}
    established = Counter(port for host, port, state, _ in rows if state == "01" and host == "0100007F" and port in listening)
    return {port: established[port] for port in sorted(listening)}


def singbox_ports() -> dict[int, int]:
    """SOCKS ports of this container's sing-box with their live connection counts (read from /proc, no credentials)."""
    inodes: set[str] = set()
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if Path(f"/proc/{pid}/comm").read_text().strip() != "sing-box":
                continue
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
        return {}


def choose_ports(counts: dict[int, int], wanted: int) -> tuple[list[int], int]:
    """The `wanted` nodes the parser uses most (most live connections). Returns (ports, how many nodes are in use at all);
    when nothing is connected (the parser is idle) a random sample, which is mostly dead nodes."""
    in_use = sorted((p for p, c in counts.items() if c > 0), key=lambda p: (-counts[p], p))
    if in_use:
        return in_use[:wanted], len(in_use)
    return random.sample(sorted(counts), min(wanted, len(counts))), 0


def load_ids(path: str) -> dict[str, str]:
    try:
        data = json.loads(Path(path).read_bytes())
    except (OSError, ValueError):
        return {}
    return {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}


def hidden_total(client) -> int:
    """Raw 'cannot see user' answers plus user-level conclusions (either one means the exit said so)."""
    return client.stats["gql_tab_hidden_answers"] + client.stats["gql_tab_no_user"]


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
                hidden_before = hidden_total(client)
                glabel, _gposts = await client.fetch_user_replies_gql(name)
                if glabel == "ok":
                    counts["ok"] += 1
                elif hidden_total(client) > hidden_before:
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


async def geo_of(proxy: str) -> str:
    """Two-letter country of an exit (ipinfo.io through the exit), '??' when it cannot be told."""
    from curl_cffi.requests import AsyncSession

    try:
        session_opts, request_opts = transport_options(proxy)
        async with AsyncSession(timeout=12, **session_opts) as session:
            response = await session.get("https://ipinfo.io/country", **request_opts)
        text = response.text.strip()
        return text if response.status_code == 200 and len(text) == 2 else "??"
    except Exception:  # noqa: BLE001
        return "??"


async def survey(exits: list[str], names: list[str], ids: dict, first: int = 5, concurrency: int = 8, geo: bool = False, factory=None, geo_fn=None) -> dict:
    """One query per (exit, user), every exit on its own: is "cannot see user" a property of the user, or of the exit?
    Users are the outer loop, so one exit gets one query per round (no GraphQL rate limit), exits run `concurrency` at a time."""
    def make(proxy: str):
        if factory is not None:
            return factory(proxy)
        client = ThreadsHttpClient(MixedPool(None, ProxyPool([proxy]), 1.0), timeout=25.0, attempts=1, parse_workers=None)
        client._tab_gql = False
        client._tab_first = first
        return client

    clients = {proxy: make(proxy) for proxy in exits}
    names = [n for n in names if n.lower() in ids]
    for client in clients.values():
        for name in names:
            client._user_ids[name.lower()] = ids[name.lower()]
    outcome: dict[str, dict[str, str]] = {proxy: {} for proxy in exits}
    sem = asyncio.Semaphore(concurrency)

    async def one(proxy: str, name: str) -> None:
        async with sem:
            client = clients[proxy]
            getattr(client, "_gql_block", {}).clear()
            getattr(client, "_gql_tab_skip", {}).clear()
            hidden0, rejected0 = hidden_total(client), client.status_kinds["401_gql"]
            label, _posts = await client.fetch_user_replies_gql(name)
            if label == "ok":
                outcome[proxy][name] = "ok"
            elif hidden_total(client) > hidden0:
                outcome[proxy][name] = "hidden"
            elif client.status_kinds["401_gql"] > rejected0:
                outcome[proxy][name] = "401"
            else:
                outcome[proxy][name] = "fail"

    for name in names:
        await asyncio.gather(*(one(proxy, name) for proxy in exits))
    countries = dict.fromkeys(exits, "--")
    if geo:
        found = await asyncio.gather(*(geo_fn(p) if geo_fn else geo_of(p) for p in exits))
        countries = dict(zip(exits, found))
    for client in clients.values():
        close = getattr(client, "close", None)
        if close:
            close()
    return {"names": names, "exits": exits, "outcome": outcome, "countries": countries}


def render_survey(result: dict) -> str:
    names, exits, outcome, countries = result["names"], result["exits"], result["outcome"], result["countries"]
    per_exit = {proxy: Counter(outcome[proxy].values()) for proxy in exits}
    order = sorted(exits, key=lambda p: (-per_exit[p]["hidden"], -per_exit[p]["401"], p))
    lines = [f"{len(exits)} exits x {len(names)} users, one query each (users: {', '.join('@' + n for n in names)})", "",
             "exit  country   ok  hidden  401  fail  order (o ok, h hidden, 4 401, f fail; one letter per user)"]
    for rank, proxy in enumerate(order, 1):
        c = per_exit[proxy]
        seq = "".join({"ok": "o", "hidden": "h", "401": "4", "fail": "f"}[v] for v in outcome[proxy].values())
        lines.append(f"#{rank:02d}   {countries[proxy]:7s} {c['ok']:3d} {c['hidden']:7d} {c['401']:4d} {c['fail']:5d}  {seq}")
    total = sum(per_exit.values(), Counter())
    lines += ["", f"all queries: ok {total['ok']}, hidden {total['hidden']}, 401 {total['401']}, fail {total['fail']}"]
    by_country: dict[str, Counter] = {}
    for proxy in exits:
        by_country.setdefault(countries[proxy], Counter()).update(per_exit[proxy])
    if len(by_country) > 1 or "--" not in by_country:
        lines.append("by country (exits, ok / hidden / 401 / fail):")
        for country, c in sorted(by_country.items(), key=lambda kv: -kv[1]["hidden"]):
            lines.append(f"  {country}: {sum(1 for p in exits if countries[p] == country)} exits, {c['ok']} / {c['hidden']} / {c['401']} / {c['fail']}")
    both = 0
    for name in names:
        seen = {outcome[p].get(name) for p in exits}
        if "hidden" in seen and "ok" in seen:
            both += 1
    ever_hidden = sum(1 for n in names if any(outcome[p].get(n) == "hidden" for p in exits))
    lines += ["", f"users hidden on at least one exit: {ever_hidden} of {len(names)}; of them ok on another exit: {both}",
              "  (all of them => 'cannot see user' depends on the exit, retrying on another exit helps; none => it depends on the user)"]
    exits_with_hidden = sum(1 for p in exits if per_exit[p]["hidden"])
    lines.append(f"exits that answered 'hidden' at least once: {exits_with_hidden} of {len(exits)}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("users", nargs="*", help="usernames, with or without @")
    parser.add_argument("--ids-file", default="data/user_ids.json", help="username -> userID file of the parser")
    parser.add_argument("--random", type=int, default=0, help="add this many random users from the ids file (controls)")
    parser.add_argument("--nodes", type=int, default=8, help="use this many local sing-box nodes (0 = straight from this machine)")
    parser.add_argument("--first", type=int, default=5, help="replies asked per query (the parser uses graphql_tab_first)")
    parser.add_argument("--pause", type=float, default=1.5, help="seconds between queries (a GraphQL rate limit per exit answers 401)")
    parser.add_argument("--survey", action="store_true", help="one query per (exit, user) on every exit in use, plus the country of each exit")
    parser.add_argument("--geo", action="store_true", help="with --survey: look up the country of every exit (ipinfo.io through the exit)")
    parser.add_argument("--max-users", type=int, default=8, help="with --survey: how many users")
    parser.add_argument("--trials", type=int, default=2, help="queries per user and variant (different exits)")
    args = parser.parse_args()

    ids = load_ids(args.ids_file)
    names = list(dict.fromkeys(u.lstrip("@") for u in args.users if u.strip("@")))
    pool_names = [n for n in ids if n not in {x.lower() for x in names}]
    names += random.sample(pool_names, min(args.random, len(pool_names)))
    if not names:
        sys.exit("no usernames (give some, or --random N with a user_ids.json)")

    if args.survey:
        counts = singbox_ports()
        in_use = sorted((p for p, c in counts.items() if c > 0), key=lambda p: (-counts[p], p))
        if not in_use:
            sys.exit("the parser holds no live connections to any node (idle?): nothing to survey")
        chosen_names = [n for n in names if n.lower() in ids][: args.max_users]
        print(f"survey of {len(in_use)} exits the parser is connected to, {len(chosen_names)} users (userIDs known for {len(chosen_names)} of {len(names)})")
        print(render_survey(asyncio.run(survey([f"socks5h://127.0.0.1:{p}" for p in in_use], chosen_names, ids, args.first, geo=args.geo))))
        return
    counts = singbox_ports() if args.nodes > 0 else {}
    if counts:
        chosen, in_use = choose_ports(counts, args.nodes)
        pool = MixedPool(None, ProxyPool([f"socks5h://127.0.0.1:{p}" for p in chosen]), 1.0)
        print(f"via {len(chosen)} of {in_use} nodes the parser is connected to ({len(counts)} ports in all, the rest are candidates that did not open Threads)"
              if in_use else f"WARNING: the parser holds no live connections (idle?): {len(chosen)} random of {len(counts)} ports, mostly dead nodes")
        print(f"userIDs: {len(ids)} known, {sum(1 for n in names if n.lower() in ids)} of the {len(names)} users")
    else:
        pool = DirectPool()
        print("no local sing-box nodes found: requests go straight from this machine (--nodes 0 asks for that)")
    client = ThreadsHttpClient(pool, timeout=25.0, attempts=3, parse_workers=None)
    rows = asyncio.run(probe(names, args.first, args.pause, client=client, ids=ids, trials=args.trials))
    print(render(rows, client))


if __name__ == "__main__":
    main()
