#!/usr/bin/env python3
"""Where do the data blocks lie on a real page, and what would stopping the download early save? (run via scripts/probe_pages.sh)

The parser reads only the <script data-sjs> blocks that contain a marker ("direct_replies" on a post page, "thread_items" on a
Replies tab), yet it downloads, decompresses and hands to Python the whole ~1 MB page. For real pages (fetched through the nodes the
parser uses) this measures, per page kind:
  - the share of the page that ends at the last marker block ("needed prefix"),
  - for a rule "stop G bytes after a marker block when no further marker block starts within G bytes": the share of the page that
    would be read and whether the REAL extractor returns exactly the same posts from that prefix as from the whole page.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import statistics
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

GAPS_KB = (10, 30, 60, 120)
BASE = "https://www.threads.com"


def marker_blocks(html: str, marker: str) -> list[tuple[int, int]]:
    """(start, end) of every <script ... data-sjs ...> block whose body contains `marker`; end is after "</script>"."""
    spans = []
    if marker not in html:
        return spans
    pos = 0
    while True:
        end = html.find("</script>", pos)
        if end == -1:
            return spans
        start = html.rfind("<script", pos, end)
        pos = end + 9
        if start == -1:
            continue
        head_end = html.find(">", start, end)
        if head_end == -1 or "data-sjs" not in html[start:head_end]:
            continue
        if marker in html[head_end + 1 : end]:
            spans.append((start, end + 9))
    return spans


def cut_for_gap(spans: list[tuple[int, int]], gap: int, total: int) -> int:
    """Where a reader that stops `gap` bytes after a marker block (when the next one does not start within `gap`) would stop."""
    if not spans:
        return total
    for i, (_start, end) in enumerate(spans):
        nxt = spans[i + 1][0] if i + 1 < len(spans) else None
        if nxt is None or nxt - end > gap:
            return min(total, end + gap)
    return total


def analyze(html: str, marker: str, extractor, arg: str, gaps_kb=GAPS_KB) -> dict | None:
    """One page: needed prefix and, per gap, the share read and whether the extractor's result is unchanged."""
    total = len(html)
    spans = marker_blocks(html, marker)
    if not spans or total == 0:
        return None
    full = {p.external_id for p in extractor(html, arg)}
    out = {"total": total, "blocks": len(spans), "needed": spans[-1][1] / total, "posts": len(full), "gaps": {}}
    for g in gaps_kb:
        cut = cut_for_gap(spans, g * 1024, total)
        got = {p.external_id for p in extractor(html[:cut], arg)}
        out["gaps"][g] = {"read": cut / total, "same": got == full, "lost": len(full - got)}
    return out


def summarize(label: str, results: list[dict], failed: int) -> str:
    if not results:
        return f"{label}: no usable page ({failed} failed)"
    med = statistics.median
    lines = [
        f"{label}: {len(results)} pages ({failed} failed or without data), median size {med(r['total'] for r in results) / 1024:.0f} KB, "
        f"median {med(r['blocks'] for r in results):.0f} data blocks, median {med(r['posts'] for r in results):.0f} posts",
        f"  the last data block ends at {100 * med(r['needed'] for r in results):.0f}% of the page (median; "
        f"{100 * min(r['needed'] for r in results):.0f}%..{100 * max(r['needed'] for r in results):.0f}%)",
        "  stop G KB after a data block when no further one starts within G KB:",
    ]
    for g in sorted(results[0]["gaps"]):
        reads = [r["gaps"][g]["read"] for r in results]
        same = sum(1 for r in results if r["gaps"][g]["same"])
        lost = sum(r["gaps"][g]["lost"] for r in results)
        lines.append(f"    G={g:3d} KB: reads {100 * statistics.mean(reads):3.0f}% of the page (saves {100 * (1 - statistics.mean(reads)):3.0f}%), "
                     f"same posts on {same} of {len(results)} pages, {lost} posts lost in total")
    return "\n".join(lines)


def sample_hot(path: str, count: int) -> list[tuple[str, str]]:
    """(url, parent pk) of random tracked hot posts."""
    try:
        posts = json.loads(Path(path).read_bytes()).get("posts", {})
    except (OSError, ValueError):
        return []
    rows = [(pk, v) for pk, v in posts.items() if isinstance(v, list) and len(v) >= 2 and v[0] and v[1]]
    rows = random.sample(rows, min(count, len(rows)))
    return [(f"{BASE}/@{v[0]}/post/{v[1]}", pk) for pk, v in rows]


def sample_tabs(path: str, count: int) -> list[tuple[str, str]]:
    try:
        targets = json.loads(Path(path).read_bytes()).get("targets", {})
    except (OSError, ValueError):
        return []
    names = random.sample(list(targets), min(count, len(targets)))
    return [(f"{BASE}/@{n}/replies", n) for n in names]


async def run(urls: list[tuple[str, str]], marker: str, extractor, client, concurrency: int = 4) -> tuple[list[dict], int]:
    sem = asyncio.Semaphore(concurrency)
    results: list[dict] = []
    failed = 0

    async def one(url: str, arg: str) -> None:
        nonlocal failed
        async with sem:
            try:
                proxy = client._pool.next()
                response = await client._get(proxy, client._pool.source(proxy), url, 25.0)
                if response.status_code != 200:
                    failed += 1
                    return
                html = response.content.decode("utf-8", "replace")
                found = analyze(html, marker, extractor, arg)
                if found is None:
                    failed += 1
                else:
                    results.append(found)
            except Exception:  # noqa: BLE001
                failed += 1

    await asyncio.gather(*(one(u, a) for u, a in urls))
    return results, failed


def main() -> None:
    from probe_tab import choose_ports, singbox_ports
    from scraper.http_client import ThreadsHttpClient
    from scraper.mixed_pool import MixedPool
    from scraper.proxies import ProxyPool
    from scraper.threads_parse import _extract_ssr_reply_posts, _extract_ssr_user_replies

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pages", type=int, default=16, help="pages per kind")
    parser.add_argument("--nodes", type=int, default=6, help="local sing-box nodes the parser is connected to")
    parser.add_argument("--hot-file", default="data/hot_posts.json")
    parser.add_argument("--state", default="data/targets_state.json")
    args = parser.parse_args()

    counts = singbox_ports()
    if not counts:
        sys.exit("no local sing-box nodes found: run it inside the parser container")
    chosen, in_use = choose_ports(counts, args.nodes)
    pool = MixedPool(None, ProxyPool([f"socks5h://127.0.0.1:{p}" for p in chosen]), 1.0)
    client = ThreadsHttpClient(pool, timeout=25.0, attempts=1, parse_workers=None)
    print(f"via {len(chosen)} of {in_use} nodes the parser is connected to; {args.pages} pages per kind (about 1 MB each)")
    hot = sample_hot(args.hot_file, args.pages)
    tabs = sample_tabs(args.state, args.pages)
    if not hot and not tabs:
        sys.exit("no hot posts / targets found (--hot-file / --state)")
    for label, urls, marker, extractor in (
        ("post page (hot post replies)", hot, "direct_replies", _extract_ssr_reply_posts),
        ("Replies tab page", tabs, "thread_items", _extract_ssr_user_replies),
    ):
        results, failed = asyncio.run(run(urls, marker, extractor, client))
        print()
        print(summarize(label, results, failed))
    client.close()


if __name__ == "__main__":
    main()
