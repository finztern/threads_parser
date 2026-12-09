"""dispatch_posts: filter by max_age, dedup via SeenCache, rate-limit via
TokenBucket, batch-send to store_items via pipeline.send_batch.
"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone

import httpx

# Age of an item when we fetch it, in seconds: diagnostic buckets for "new vs already known to Exorde".
AGE_EDGES = (120, 300, 900, 3600, 21600)
AGE_LABELS = ("<2m", "2-5m", "5-15m", "15-60m", "1-6h", ">6h")


def age_bucket(post: RawThreadsPost, now: datetime) -> int:
    age = (now - post.created_at.astimezone(timezone.utc)).total_seconds()
    for i, edge in enumerate(AGE_EDGES):
        if age < edge:
            return i
    return len(AGE_EDGES)

from scraper.pipeline import RawThreadsPost, build_payload, check_url_duplicates, send_batch
from scraper.state import SeenCache, TokenBucket
from scraper.textfilter import skip_reason


def record_sent(ids, path: str | None = None) -> None:
    """Audit hook: append "epoch<TAB>id" of every item the collector confirmed to the file in SENT_IDS_FILE (unset = off). With several
    parser processes this is how the number of DIFFERENT items sent per second is counted (an item that two shards both send counts twice
    in their sent/s, once here)."""
    path = path if path is not None else os.getenv("SENT_IDS_FILE", "")
    if not path or not ids:
        return
    now = int(time.time())
    try:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write("".join(f"{now}\t{item}\n" for item in ids))
    except OSError:
        pass  # an audit must never stop the parser


async def dispatch_posts(
    raw_posts: list[RawThreadsPost],
    cfg: dict,
    client: httpx.AsyncClient,
    token_bucket: TokenBucket,
    seen_cache: SeenCache,
) -> dict[str, int]:
    """Filter by max_age, dedup via
    SeenCache, rate-limit via TokenBucket, batch-send to store_items.
    Returns counters for logging.
    """
    max_age_seconds = cfg.get("max_age_seconds", 86400)
    token_wait_timeout = cfg.get("token_wait_timeout_seconds", 10)
    batch_max_items = cfg.get("batch_max_items", 200)
    store_endpoint = cfg["store_endpoint"]

    now = datetime.now(timezone.utc)
    fresh = [
        p for p in raw_posts if (now - p.created_at.astimezone(timezone.utc)).total_seconds() <= max_age_seconds
    ]

    # Optional minimum text length (characters, surrounding whitespace ignored). Checked before the
    # dedup claim and the url check, so short posts cost nothing. 0 = off.
    # text_only (default on): posts with images or videos are dropped. Links are kept and appended to
    # the content (drop_links: true restores the old behaviour). Emoji and URLs do not count towards
    # min_text_length (see scraper/textfilter.py).
    min_text_length = int(cfg.get("min_text_length", 7))
    text_only = bool(cfg.get("text_only", True))
    drop_links = bool(cfg.get("drop_links", False))
    candidates = []
    too_short = non_text = 0
    for p in fresh:
        reason = skip_reason(p, min_text_length, text_only, drop_links)
        if reason == "non_text":
            non_text += 1
        elif reason == "too_short":
            too_short += 1
        else:
            candidates.append(p)

    claimed: list[RawThreadsPost] = []
    duplicates = 0
    for post in candidates:
        if await seen_cache.try_claim(post.external_id):
            claimed.append(post)
        else:
            duplicates += 1

    # Skip URLs Exorde already has. FAIL CLOSED: if the check did not succeed for a URL it is not
    # sent (the claim is released, so it is retried on a later cycle).
    remote_duplicates = 0
    remote_duplicates_replies = 0  # subset of remote_duplicates that are replies (yield statistics)
    url_unverified = 0
    ages: dict[str, int] = {}  # age_new_<bucket> / age_known_<bucket>: how fresh is what Exorde lacks / has
    url_check_endpoint = cfg.get("url_check_endpoint")
    if url_check_endpoint and claimed:
        known, unverified = await check_url_duplicates(
            client, url_check_endpoint, [p.url for p in claimed], timeout=cfg.get("url_check_timeout_seconds", 10)
        )
        still: list[RawThreadsPost] = []
        for post in claimed:
            if post.url in known:
                key = f"age_known_{age_bucket(post, now)}"
                ages[key] = ages.get(key, 0) + 1
                remote_duplicates += 1
                remote_duplicates_replies += bool(post.external_parent_id)
                await seen_cache.confirm(post.external_id)  # remember: do not ask again
            elif post.url in unverified:
                url_unverified += 1
                await seen_cache.release(post.external_id)
            else:
                key = f"age_new_{age_bucket(post, now)}"
                ages[key] = ages.get(key, 0) + 1
                still.append(post)
        claimed = still

    to_send: list[RawThreadsPost] = []
    rate_limited = 0
    for post in claimed:
        if not await token_bucket.acquire(timeout=token_wait_timeout):
            rate_limited += 1
            await seen_cache.release(post.external_id)
            continue
        to_send.append(post)

    sent = 0
    sent_replies = 0
    unconfirmed = 0
    for i in range(0, len(to_send), batch_max_items):
        chunk = to_send[i : i + batch_max_items]
        payloads = [build_payload(p) for p in chunk]
        confirmed_ids, failed_ids = await send_batch(client, store_endpoint, payloads)
        record_sent([p.external_id for p in chunk if p.external_id in confirmed_ids])

        for post in chunk:
            if post.external_id in confirmed_ids:
                await seen_cache.confirm(post.external_id)
                sent += 1
                sent_replies += bool(post.external_parent_id)
            else:
                await seen_cache.release(post.external_id)
                unconfirmed += 1

    return {
        "fetched": len(raw_posts),
        "fresh": len(fresh),
        "to_send": len(to_send),
        "sent": sent,
        "unconfirmed": unconfirmed,
        "duplicates": duplicates,
        "remote_duplicates": remote_duplicates,
        "rate_limited": rate_limited,
        "too_short": too_short,
        "non_text": non_text,
        # Yield statistics: replies are the posts with a non-empty parent id.
        "fresh_replies": sum(1 for p in fresh if p.external_parent_id),
        "remote_dup_replies": remote_duplicates_replies,
        "sent_replies": sent_replies,
        "url_unverified": url_unverified,
        **ages,
    }
