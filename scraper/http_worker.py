"""HTTP mode runner: no browser, no accounts. Every cycle fetches all
targets through the rotating proxy pool with bounded concurrency and hands
the posts/replies to the shared dispatch (max_age filter, SeenCache dedup,
TokenBucket, batch POST to store_items).
"""
from __future__ import annotations

import asyncio
import os
import random
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import httpx

from scraper.config import ConfigStore
from scraper.constants import BASE_DIR, LOGGER
from scraper.discovery import TargetRegistry
from scraper.budget import AutoBudget
from scraper.hotposts import HotPosts
from scraper.http_client import ReplyTracker, ThreadsHttpClient, make_url_check_poster
from scraper.proxies import ProxyPool
from scraper.mixed_pool import MixedPool
from scraper.search_words import SearchWords, parse_shard
from scraper.shard import make_owner
from scraper.ipv6_pool import Ipv6Pool
from scraper.tor_pool import TorPool
from scraper.vpn import VpnPool, load_nodes, make_vpn_probe, make_vpn_url_check_poster
from scraper.state import SeenCache, TokenBucket
from scraper.pipeline import configure_url_check, set_url_check_poster
from scraper.url_check_nodes import UrlCheckNodes, endpoint_is_local, resolve_url_check_mode
from scraper.worker import AGE_LABELS, dispatch_posts


def _rss_mb() -> int:
    """Resident memory of this process in MB (0 when /proc is not available)."""
    try:
        with open("/proc/self/status", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) // 1024
    except (OSError, ValueError):
        pass
    return 0


def _resolve(path_str: str) -> Path:
    path = Path(path_str)
    return path if path.is_absolute() else BASE_DIR / path


def load_targets(cfg: dict) -> list[str]:
    """Usernames from config.yaml `targets` (type: profile) plus the optional
    `targets_file` (one username per line, '#' comments). Re-read every cycle.
    """
    names: list[str] = []
    for target in cfg.get("targets", []) or []:
        if target.get("type") == "profile" and target.get("value"):
            names.append(str(target["value"]).lstrip("@"))

    targets_file = cfg.get("targets_file")
    if targets_file:
        path = _resolve(targets_file)
        if path.is_file():
            for line in path.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if line and not line.startswith("#"):
                    names.append(line.lstrip("@"))

    return list(dict.fromkeys(names))  # dedupe, keep order


async def http_runner(
    config_store: ConfigStore,
    token_bucket: TokenBucket,
    seen_cache: SeenCache,
    stop_event: asyncio.Event,
) -> None:
    cfg = config_store.get()
    tor_instances = int(os.getenv("TOR_INSTANCES", "0") or 0)
    ipv6_prefixes = os.getenv("IPV6_PREFIX", "").strip()
    try:
        if ipv6_prefixes:
            # IPv6 mode: no proxies, a random address of your own /64 per request (see ipv6_pool.py).
            pool = Ipv6Pool(ipv6_prefixes)
            tor_instances = 0
        elif os.getenv("VPN_ONLY", "").strip() == "1" and os.getenv("VPN_SOURCES_EXTRA", "").strip():
            # Home mode: no Tor, every request goes through the exits of the own subscription (see vpn_harvest.py).
            pool = MixedPool(None, None, 1.0, cooldown=float(cfg.get("proxy_cooldown_seconds", 120)))
            LOGGER.info("http mode: own VPN subscription only (no Tor), exits appear after the first harvest")
        elif tor_instances > 0:
            # Tor mode: proxies.txt is not used; every request gets its own circuit (see tor_pool.py).
            pool = TorPool(os.getenv("TOR_HOST", "tor"), int(os.getenv("TOR_BASE_PORT", "9050")), tor_instances,
                           circuit_reuse=int(cfg.get("tor_circuit_reuse", 1)))
            # Optional static proxies next to Tor (proxies.txt, a secret): a share of the requests goes through them.
            static_share = float(cfg.get("static_proxy_share", 0.0))
            proxies_path = _resolve(cfg.get("proxies_file", "proxies.txt"))
            if static_share > 0 and (cfg.get("proxy_sources") or cfg.get("vpn_sources") or os.getenv("VPN_SOURCES_EXTRA", "").strip()):
                # Free public lists: the harvester fills the static list in the background (see proxy_harvest.py).
                pool = MixedPool(pool, None, static_share, cooldown=float(cfg.get("proxy_cooldown_seconds", 120)))
                LOGGER.info("http mode: Tor + harvested free proxies, %.0f%% of requests once the first harvest is done", 100 * static_share)
            elif static_share > 0 and proxies_path.is_file():
                try:
                    static_pool = ProxyPool.from_file(proxies_path, cooldown_seconds=cfg.get("proxy_cooldown_seconds", 120))
                    pool = MixedPool(pool, static_pool, static_share)
                    LOGGER.info("http mode: +%d static proxies, %.0f%% of requests", len(static_pool), 100 * static_share)
                except ValueError:
                    LOGGER.warning("static proxies requested but %s has no usable lines; Tor only", proxies_path)
        else:
            pool = ProxyPool.from_file(
                _resolve(cfg.get("proxies_file", "proxies.txt")),
                cooldown_seconds=cfg.get("proxy_cooldown_seconds", 120),
            )
    except (FileNotFoundError, ValueError) as exc:
        LOGGER.error("cannot start http mode: %s", exc)
        return

    if isinstance(pool, Ipv6Pool):
        http_timeout = cfg.get("http_timeout_seconds", 15)
        http_attempts = cfg.get("http_attempts", 3)
    elif tor_instances > 0 or (isinstance(pool, MixedPool) and pool._tor is None):  # noqa: SLF001
        if tor_instances > 0:
            LOGGER.info("http mode: Tor, %d instances (new circuit per request)", len(pool))
        # Tor is slower than a proxy and many exits are blocked: longer timeout, more retries.
        http_timeout = max(float(cfg.get("http_timeout_seconds", 15)), float(cfg.get("tor_http_timeout_seconds", 30)))
        http_attempts = max(int(cfg.get("http_attempts", 3)), int(cfg.get("tor_http_attempts", 5)))
    else:
        LOGGER.info("http mode: %d proxies in pool", len(pool))
        http_timeout = cfg.get("http_timeout_seconds", 15)
        http_attempts = cfg.get("http_attempts", 3)
    client = ThreadsHttpClient(
        pool,
        timeout=http_timeout,
        attempts=http_attempts,
        parse_workers=cfg.get("parse_workers"),
        error_cooldown=cfg.get("proxy_error_cooldown_seconds", 600),
        concurrency=int(cfg.get("http_concurrency", 30)),
        static_timeout=float(cfg.get("static_timeout_seconds", 12)),
    )
    user_ids_path = _resolve(cfg.get("user_ids_file", "data/user_ids.json"))
    loaded_ids = client.load_user_ids(user_ids_path)
    if loaded_ids:
        LOGGER.info("user ids: %d loaded from %s (the GraphQL Replies tab needs them)", loaded_ids, user_ids_path)
    tracker = ReplyTracker()

    owner = make_owner(os.getenv("PARSER_SHARD", ""))
    if owner is not None:
        LOGGER.info("shard %s: this instance owns only its part of the usernames", os.getenv("PARSER_SHARD"))
    disc = cfg.get("discovery", {}) or {}
    discovery_on = bool(disc.get("enabled", True))
    registry = TargetRegistry(
        _resolve(disc.get("state_file", "data/targets_state.json")) if discovery_on else None,
        min_interval=disc.get("min_interval_seconds", 300),
        max_interval=disc.get("max_interval_seconds", 21600),
        seed_interval=cfg.get("poll_interval_seconds", 30),
        max_known=disc.get("max_known_targets", 400_000),
        owns=owner,
    )
    if discovery_on:
        registry.load()

    # Hot posts: post pages are opened by expected yield, not via the profile that lists them.
    hot: HotPosts | None = None
    if cfg.get("hot_posts", True):
        hot = HotPosts(
            _resolve(cfg.get("hot_state_file", "data/hot_posts.json")),
            max_age=float(cfg.get("reply_post_max_age_seconds", 7 * 86400)),
            min_growth=int(cfg.get("reply_min_growth", 4)),
            base_interval=float(cfg.get("hot_base_interval_seconds", 300)),
            min_interval=float(cfg.get("hot_min_interval_seconds", 90)),
            max_misses=int(cfg.get("hot_max_misses", 5)),
            max_posts=int(cfg.get("hot_max_posts", 200_000)),
            owns=owner,
            fresh_min_interval=float(cfg.get("hot_fresh_min_interval_seconds", 45)),
        )
        hot.load()

    # Auto budget: tunes profile pages vs hot post pages and the repeat interval from measured yield.
    budget: AutoBudget | None = None
    if hot is not None and cfg.get("auto_budget", True):
        budget = AutoBudget(
            _resolve(cfg.get("budget_state_file", "data/budget.json")),
            profiles=int((cfg.get("discovery", {}) or {}).get("max_targets_per_cycle", 1500)),
            hot=int(cfg.get("hot_posts_per_cycle", 2000)),
            base_interval=float(cfg.get("hot_base_interval_seconds", 300)),
            # With the Replies tab, profile targets pay far more than hot post pages: start by moving budget to targets.
            # With graphql_hot a hot page costs ~85 KB instead of ~1 MB, so the better direction is the opposite one, and a floor
            # keeps the hill-climb from sliding to the minimum (it did, after a restart left the pipeline empty).
            direction=1 if (cfg.get("graphql_hot", False) or not cfg.get("replies_tab", True)) else -1,
            # budget_hot_min works with or without graphql_hot (default: 1000 with it, 100 without). In a 30-minute run without the
            # floor the hill-climb slid to 265 hot pages per cycle (the tuned parser had ~2263) and sent/s fell from 22.9 to 14.5 at the
            # same request rate: a hot page brings ~3 new items, a Replies-tab page ~1.
            hot_bounds=(int(cfg.get("budget_hot_min", 1000 if cfg.get("graphql_hot", False) else 100)), 4000),
        )
        budget.load()

    # One client for url-check and store_items. Defaults (20 keepalive connections, 5 s expiry, no
    # retries) force a new TLS handshake for most of ~100 parallel dispatches and fail under bursts.
    # retries=2 only repeats failed CONNECTs, so nothing is ever sent twice.
    store_transport = httpx.AsyncHTTPTransport(
        retries=2,
        limits=httpx.Limits(max_connections=128, max_keepalive_connections=128, keepalive_expiry=10.0),
    )
    # url-check: VPN nodes from vpn_nodes.txt (fastest healthy one, automatic replacement) when the file
    # has nodes; otherwise through the proxy pool (fresh proxy + connection per request).
    # url_check_direct (default on): the url-check API is called straight from this host (no VPN, no proxy).
    # url_check_mode (read at start): host = straight from this machine, vpn = through the fastest VPN nodes of the
    # subscription (they keep parsing too), legacy = vpn_nodes.txt / the whole proxy pool (old url_check_direct: false).
    url_mode = resolve_url_check_mode(cfg)
    url_nodes: UrlCheckNodes | None = None
    if url_mode == "vpn":
        if endpoint_is_local(cfg.get("url_check_endpoint", "")):
            LOGGER.warning(
                "url_check_mode: vpn, but url_check_endpoint is on this host/LAN, which VPN nodes cannot reach: "
                "url-check goes direct from this host"
            )
            url_mode = "host"
        elif not (cfg.get("vpn_sources") or os.getenv("VPN_SOURCES_EXTRA", "").strip()) or not isinstance(pool, MixedPool):
            LOGGER.warning("url_check_mode: vpn needs a VPN subscription (VPN_SOURCES_EXTRA / vpn_sources): url-check goes direct from this host")
            url_mode = "host"
        else:
            url_nodes = UrlCheckNodes(
                cfg["url_check_endpoint"],
                nodes=int(cfg.get("url_check_vpn_nodes", 10)),
                timeout=float(cfg.get("url_check_timeout_seconds", 10)),
                fallback_host=bool(cfg.get("url_check_vpn_fallback_host", True)),
                cooldown_seconds=float(cfg.get("url_check_vpn_cooldown_seconds", 60)),
            )
            set_url_check_poster(url_nodes.poster())
            LOGGER.info(
                "url-check: through the %d fastest VPN nodes once the subscription is harvested (%s meanwhile)",
                url_nodes._want, "this host" if url_nodes._fallback_host else "nothing is sent",  # noqa: SLF001
            )
    vpn = None if url_mode != "legacy" else await _start_vpn(cfg)
    if url_mode == "host":
        LOGGER.info("url-check: direct from this host (url_check_mode: vpn routes it through the fastest VPN nodes)")
        set_url_check_poster(None)
    elif url_mode == "vpn":
        pass  # poster already set above
    elif vpn is not None:
        set_url_check_poster(make_vpn_url_check_poster(vpn))
    else:
        # The url-check API may be IPv4-only: in IPv6 mode it is always called directly.
        via_pool = cfg.get("url_check_via_proxy", True) and not isinstance(pool, Ipv6Pool)
        set_url_check_poster(make_url_check_poster(pool) if via_pool else None)
    loop_lag = {"max": 0.0}
    tune: dict = {"conc": None, "cfg_conc": None, "prev_conc": None, "prev_rps": 0.0, "hold": 0}
    lag_task = asyncio.create_task(_lag_monitor(loop_lag))
    harvest_task = asyncio.create_task(_harvest_loop(pool, config_store, stop_event)) if isinstance(pool, MixedPool) else None
    vpn_task = asyncio.create_task(_vpn_loop(pool, config_store, stop_event, url_nodes)) if isinstance(pool, MixedPool) else None
    profile_task = None
    if float(os.getenv("PROFILE_SECONDS", "0") or 0) > 0:
        from scraper.profiling import profile_main_thread

        profile_task = asyncio.create_task(profile_main_thread(float(os.environ["PROFILE_SECONDS"])))
    # Continuous flow: a cycle does not wait for its last slow requests. Counters are shared by all
    # cycles (cleared at every cycle start), so late jobs still count into the cycle that is running.
    totals: Counter[str] = Counter()
    timing: Counter[str] = Counter()
    live: set[asyncio.Task] = set()  # all jobs still running, from this and earlier cycles
    # Set whenever a job finishes. Waiting on this is O(1) per completion; asyncio.wait() over
    # hundreds of live tasks re-registered a callback on every one of them each time (~10% of a core).
    job_done = asyncio.Event()
    inflight_targets: set[str] = set()  # profiles being fetched right now (never started twice)
    inflight_hot: set[str] = set()  # post pks being fetched right now
    inflight_search: set[str] = set()  # search words being fetched right now
    search_words = SearchWords(config_store.get().get("search_words") or None, parse_shard(os.getenv("PARSER_SHARD", "")))

    def spawn(coro, bag: set[str], key: str) -> None:
        async def guarded() -> None:
            try:
                await coro
            finally:
                bag.discard(key)

        bag.add(key)
        task = asyncio.create_task(guarded())
        live.add(task)

        def done(t: asyncio.Task) -> None:
            live.discard(t)
            job_done.set()
            if not t.cancelled():
                t.exception()  # mark retrieved; jobs log their own errors

        task.add_done_callback(done)

    async with httpx.AsyncClient(transport=store_transport) as store_client:
        try:
            loop_started = time.monotonic()
            gate_logged = False
            while not stop_event.is_set():
                cycle_start = time.monotonic()
                cfg = config_store.get()
                # After a start the VPN/free exits are not ready yet; with only dead Tor entries every request fails, which
                # wastes a cycle and feeds zeros to the auto budget. Wait (at most 3 minutes) for the first exits.
                if (
                    isinstance(pool, MixedPool)
                    and (cfg.get("vpn_sources") or os.getenv("VPN_SOURCES_EXTRA", "").strip())
                    and pool.static_counts()[1] == 0
                    and cycle_start - loop_started < (900 if pool._tor is None else 180)  # noqa: SLF001
                ):
                    if not gate_logged:
                        LOGGER.info("waiting for the first VPN/free exits before the first cycle (a few minutes)")
                        gate_logged = True
                    await _sleep(stop_event, 5)
                    continue
                disc = cfg.get("discovery", {}) or {}
                max_per_cycle = budget.profiles if budget else int(disc.get("max_targets_per_cycle", 400))
                if budget is not None and hot is not None:
                    hot.set_barren_interval(budget.base_interval)
                max_age = cfg.get("max_age_seconds", 86400)

                seeds = load_targets(cfg)
                if not seeds and not registry.stats()["known"]:
                    LOGGER.error("no targets (config.yaml `targets` / targets_file) - waiting")
                    await _sleep(stop_event, 30)
                    continue
                registry.sync_seeds(seeds)

                # Skip what earlier cycles are still fetching.
                batch = [u for u in registry.due(max_per_cycle, float(disc.get("explore_ratio", 0.3))) if u not in inflight_targets]
                hot_batch = (
                    [h for h in hot.due(budget.hot if budget else int(cfg.get("hot_posts_per_cycle", 2000))) if h[2] not in inflight_hot]
                    if hot is not None
                    else []
                )
                if not batch and not hot_batch:
                    if live:
                        await asyncio.wait(live, timeout=2.0)
                    else:
                        await _sleep(stop_event, min(cfg.get("poll_interval_seconds", 30), registry.seconds_until_next_due() + 0.5))
                    continue

                # http_concurrency limits HTTP requests (inside the client); targets in flight
                # get a little headroom so request slots stay busy between a target's two fetch rounds.
                # No requests are in flight between cycles, so the limit can be swapped safely.
                cfg_conc = max(1, int(cfg.get("http_concurrency", 30)))
                autotune = bool(cfg.get("autotune", True))
                if tune["conc"] is None or tune["cfg_conc"] != cfg_conc:  # first cycle, or edited in config.yaml
                    tune.update(conc=cfg_conc, cfg_conc=cfg_conc, prev_conc=None, hold=0)
                concurrency = tune["conc"] if autotune else cfg_conc
                client.set_concurrency(concurrency)
                if isinstance(pool, MixedPool):
                    pool.set_share(float(cfg.get("static_proxy_share", 0.0)))  # hot-reloaded from config.yaml
                if hasattr(pool, "set_scoring"):
                    pool.set_scoring(bool(cfg.get("proxy_scoring", True)))  # hot-reloaded: false = plain round-robin
                    pool.set_adaptive_timeout(bool(cfg.get("proxy_adaptive_timeout", False)))
                    pool.set_cooldown_backoff(int(cfg.get("proxy_cooldown_max_factor", 4)))
                client.set_session_reuse(
                    bool(cfg.get("reuse_sessions", True)),
                    int(cfg.get("session_max_uses", 300)),
                    bool(cfg.get("reuse_static_sessions", False)),
                )
                client.set_max_rps(float(cfg.get("max_requests_per_second", 0)))
                target_slots = max(concurrency, int(concurrency * float(cfg.get("target_concurrency_factor", 1.5))))
                sem = asyncio.Semaphore(target_slots)
                # Many tiny concurrent POSTs (url-check + store_items) starve the httpx pool and the
                # event loop, so dispatch runs through its own small limit.
                dispatch_sem = asyncio.Semaphore(max(1, int(cfg.get("dispatch_concurrency", 64))))
                configure_url_check(
                    cfg.get("url_check_batch_size", 300),
                    cfg.get("url_check_min_batch", 30),
                    cfg.get("url_check_max_wait_seconds", 2.0),
                    int(cfg.get("url_check_attempts", 1)),
                )
                fetch_replies = cfg.get("fetch_replies", True)
                reply_max_age = cfg.get("reply_post_max_age_seconds", 7 * 86400)
                reply_min_growth = max(1, int(cfg.get("reply_min_growth", 1)))
                totals.clear()
                stats_before = Counter(client.stats)
                client.error_kinds.clear()
                client.status_kinds.clear()
                # Per-cycle timing (seconds summed over targets) to see where the time goes.
                timing.clear()

                tab_on = bool(cfg.get("replies_tab", True))
                # Share of targets that also get the profile page; the rest only get the Replies tab.
                profile_ratio = min(1.0, max(0.0, float(cfg.get("profile_page_ratio", 0.2))))

                async def job(username: str) -> None:
                    posts: list = []
                    tab_posts: list = []
                    # The target slot covers only the network part. Dispatch (url-check + POST) runs
                    # after the slot is released, so slow sends never starve fetching.
                    async with sem:
                        if stop_event.is_set():
                            return
                        try:
                            t_fetch = time.monotonic()
                            # With hot posts on, reply pages are fetched by hot_job, not here.
                            reply_pages = 0
                            with_profile = (not tab_on) or hot is None or random.random() < profile_ratio
                            if with_profile or not tab_on:
                                totals["profile_pages"] += 1
                                label, posts, reply_pages = await client.fetch_target(
                                    username, tracker, reply_max_age, fetch_replies and hot is None, reply_min_growth
                                )
                                if hot is not None and posts:
                                    hot.observe(posts)
                            else:
                                label = ""
                            # The user's own replies (Replies tab): by far the best new-per-request source.
                            if tab_on and label in ("ok", ""):
                                client._tab_gql = bool(cfg.get("graphql_tabs", False))
                                client._tab_skip_seconds = float(cfg.get("graphql_tab_skip_hours", 6)) * 3600.0
                                client._hidden_strikes = max(1, int(cfg.get("graphql_hidden_exit_strikes", 2)))
                                client._gql_rest_max = float(cfg.get("graphql_rest_max_hours", 6)) * 3600.0
                                client._hidden_block_seconds = float(cfg.get("graphql_hidden_exit_block_minutes", 30)) * 60.0
                                client.set_tab_variant(str(cfg.get("graphql_tab_variant", "ours")))
                                client._tab_first = int(cfg.get("graphql_tab_first", 5))
                                try:
                                    tab_label, tab_posts = await client.fetch_user_replies(username)
                                except Exception:
                                    tab_label, tab_posts = "failed", []
                                    totals["tab_error"] += 1
                                totals["tab_pages"] += 1
                                totals[f"tab_{tab_label}"] += 1
                                if hot is not None and tab_posts and cfg.get("hot_from_tabs", True):
                                    totals["hot_tab_added"] += hot.observe_parents(
                                        tab_posts, min_replies=int(cfg.get("hot_tab_min_replies", 3))
                                    )
                                if label == "":
                                    # Tab-only: an empty tab is a normal profile, not a dead one.
                                    label = "ok" if tab_label == "empty" else tab_label
                            timing["fetch"] += time.monotonic() - t_fetch
                            timing["targets"] += 1
                            totals[f"profile_{label}"] += 1
                            totals["reply_pages"] += reply_pages

                            now = datetime.now(timezone.utc)
                            own_fresh = sum(
                                1
                                for p in posts + tab_posts
                                if p.username.lower() == username.lower()
                                and (now - p.created_at.astimezone(timezone.utc)).total_seconds() <= max_age
                            )
                            registry.report(username, label, own_fresh)
                            if discovery_on and (posts or tab_posts):
                                totals["discovered"] += registry.observe({p.username for p in posts + tab_posts})
                        except Exception:
                            totals["profile_error"] += 1
                            registry.report(username, "failed", 0)
                            LOGGER.exception("target @%s failed", username)
                            return

                    if not posts and not tab_posts:
                        return
                    try:
                        t_wait = time.monotonic()
                        async with dispatch_sem:
                            timing["dispatch_wait"] += time.monotonic() - t_wait
                            t_run = time.monotonic()
                            new_items = 0
                            if posts:
                                result = await dispatch_posts(posts, cfg, store_client, token_bucket, seen_cache)
                                totals.update(result)
                                # Items new to Exorde (rate-limited ones were new too) = this target's yield.
                                new_items += result["to_send"] + result["rate_limited"]
                                totals["profile_new"] += result["to_send"] + result["rate_limited"]
                            if tab_posts:
                                result = await dispatch_posts(tab_posts, cfg, store_client, token_bucket, seen_cache)
                                totals.update(result)
                                tab_new = result["to_send"] + result["rate_limited"]
                                new_items += tab_new
                                totals["tab_new"] += tab_new
                                totals["tab_fresh"] += result["fresh"]
                            registry.report_yield(username, new_items)
                            timing["dispatch_run"] += time.monotonic() - t_run
                            timing["dispatches"] += 1
                    except Exception:
                        totals["dispatch_error"] += 1
                        LOGGER.exception("dispatch for @%s failed", username)

                async def hot_job(username: str, code: str, pk: str) -> None:
                    async with sem:
                        if stop_event.is_set():
                            return
                        try:
                            if cfg.get("graphql_hot", False):
                                # Newest replies through the anonymous GraphQL query (~6x fewer bytes per reply than the
                                # post page, and it sees the replies the ranked page does not); the page is the fallback.
                                label, replies = await client.fetch_recent_replies(
                                    username,
                                    code,
                                    pk,
                                    first=int(cfg.get("graphql_first", 20)),
                                    max_pages=int(cfg.get("graphql_max_pages", 3)),
                                    page_age_seconds=float(cfg.get("graphql_page_age_seconds", 600)),
                                )
                                if label == "failed":
                                    client.stats["gql_fallback"] += 1
                                    label, replies = await client.fetch_post_replies(username, code, pk)
                            else:
                                label, replies = await client.fetch_post_replies(username, code, pk)
                        except Exception:
                            totals["hot_error"] += 1
                            hot.retry_later(pk)
                            LOGGER.exception("hot post %s failed", code)
                            return
                    totals["reply_pages"] += 1
                    totals["hot_pages"] += 1
                    first = hot.is_first_fetch(pk)
                    if label in ("not_found", "walled"):
                        hot.drop(pk)
                        return
                    if label == "failed":
                        totals["hot_failed"] += 1
                        hot.retry_later(pk)
                        return
                    new = 0
                    if replies:
                        if discovery_on:
                            # Reply authors are the main source of new profiles (hot mode never saw them).
                            totals["discovered"] += registry.observe({r.username for r in replies})
                        # Sharding: a reply is sent only by the instance that owns its AUTHOR; the other instance finds the same
                        # reply on its own pages, and sending it from both only produced duplicates (~70% in the collector).
                        mine = replies if owner is None else [r for r in replies if owner(r.username)]
                        try:
                            async with dispatch_sem:
                                result = await dispatch_posts(mine, cfg, store_client, token_bucket, seen_cache)
                            totals.update(result)
                            new = result["to_send"] + result["rate_limited"]
                            registry.report_yield(username, new)
                        except Exception:
                            totals["dispatch_error"] += 1
                            hot.retry_later(pk)
                            LOGGER.exception("dispatch for hot post %s failed", code)
                            return
                    totals["hot_new"] += new
                    kind = "first" if first else "again"
                    totals[f"hot_{kind}_pages"] += 1
                    totals[f"hot_{kind}_new"] += new
                    hot.report(pk, new)

                async def search_job(word: str) -> None:
                    async with sem:
                        if stop_event.is_set():
                            return
                        try:
                            label, found = await client.fetch_search(word)
                        except Exception:
                            totals["search_error"] += 1
                            LOGGER.exception("search %r failed", word)
                            return
                    totals["search_pages"] += 1
                    if label != "ok":
                        totals["search_failed"] += 1
                        return
                    if not found:
                        return
                    if hot is not None:
                        # Fresh top-level posts with replies feed the hot queue (their replies come through GraphQL).
                        totals["hot_search_added"] += hot.observe(found)
                    if discovery_on:
                        totals["discovered"] += registry.observe({p.username for p in found})
                    mine = found if owner is None else [p for p in found if owner(p.username)]  # one sender per author
                    try:
                        async with dispatch_sem:
                            result = await dispatch_posts(mine, cfg, store_client, token_bucket, seen_cache)
                        totals.update(result)
                        totals["search_new"] += result["to_send"] + result["rate_limited"]
                    except Exception:
                        totals["dispatch_error"] += 1
                        LOGGER.exception("dispatch for search %r failed", word)

                # Newest-first search: a stream of fresh posts without scraping profiles (search_on, default off).
                if cfg.get("search_on", False):
                    client.search_direct = bool(cfg.get("search_direct", False))
                    for w in search_words.take(int(cfg.get("search_per_cycle", 40))):
                        if w not in inflight_search:
                            spawn(search_job(w), inflight_search, w)
                # Hot posts go first: the request semaphore serves them before the profile fetches.
                for u, c, k in hot_batch:
                    spawn(hot_job(u, c, k), inflight_hot, k)
                for u in batch:
                    spawn(job(u), inflight_targets, u)
                # Next cycle starts as soon as the queue is drained and only a slow tail (at most
                # cycle_overlap_ratio of the slots) is still in flight; 0 = wait for everything.
                tail = int(target_slots * max(0.0, float(cfg.get("cycle_overlap_ratio", 0.5))))
                while len(live) > tail and not stop_event.is_set():
                    job_done.clear()  # no await between the check above and the clear: nothing is missed
                    await job_done.wait()
                if hot is not None:
                    hot.expire()
                    await hot.save_async()  # snapshot in slices + a writer thread: no multi-second loop stalls
                if discovery_on:
                    await registry.save_async()
                await client.save_user_ids(user_ids_path)

                delta = {k: client.stats[k] - stats_before[k] for k in client.stats}
                rs = registry.stats()
                if isinstance(pool, MixedPool):
                    parts = []
                    for src in ("tor", "static", "vpn"):
                        parts.append(
                            "%s req=%d ok=%d 429=%d timeout=%d err=%d" % (
                                src, delta.get(f"src_{src}_requests", 0), delta.get(f"src_{src}_ok", 0),
                                delta.get(f"src_{src}_429", 0), delta.get(f"src_{src}_timeout", 0),
                                delta.get(f"src_{src}_error", 0),
                            )
                        )
                    avail, total = pool.static_counts()
                    LOGGER.info(
                        "by source: %s | static_available=%d/%d | sessions=%d rss=%dMB",
                        " | ".join(parts), avail, total, client.session_count(), _rss_mb(),
                    )
                LOGGER.info(
                    "http cycle: scraped=%d ok=%d empty=%d not_found=%d failed=%d | requests=%d "
                    "blocked=%d transport_err=%d(timeout=%d) proxies_ok=%d/%d reply_pages=%d | known=%d (+%d new) "
                    "active=%d dead=%d due_now=%d | fetched=%d fresh=%d to_send=%d sent=%d "
                    "duplicates=%d remote_dup=%d unconfirmed=%d rate_limited=%d | %.0fs (%.1f sent/s, %.1f req/s)",
                    len(batch),
                    totals["profile_ok"],
                    totals["profile_empty"],
                    totals["profile_not_found"],
                    totals["profile_failed"] + totals["profile_error"],
                    delta.get("requests", 0),
                    delta.get("blocked", 0),
                    delta.get("transport_errors", 0),
                    delta.get("timeouts", 0),
                    pool.available(),
                    len(pool),
                    totals["reply_pages"],
                    rs["known"],
                    totals["discovered"],
                    rs["active"],
                    rs["dead"],
                    rs["due"],
                    totals["fetched"],
                    totals["fresh"],
                    totals["to_send"],
                    totals["sent"],
                    totals["duplicates"],
                    totals["remote_duplicates"],
                    totals["unconfirmed"],
                    totals["rate_limited"],
                    time.monotonic() - cycle_start,
                    totals["sent"] / max(time.monotonic() - cycle_start, 0.001),
                    delta.get("requests", 0) / max(time.monotonic() - cycle_start, 0.001),
                )
                if hasattr(pool, "quality_summary"):
                    scored, median_latency, weak = pool.quality_summary()
                    if scored:
                        LOGGER.info(
                            "proxy quality: scored=%d median_latency=%.1fs weak(success<50%%)=%.0f%%",
                            scored, median_latency, weak * 100,
                        )
                LOGGER.info(
                    "replies tab: pages=%d (ok=%d empty=%d failed=%d walled=%d) fresh=%d new=%d = %.2f new/page",
                    totals["tab_pages"],
                    totals["tab_ok"],
                    totals["tab_empty"],
                    totals["tab_failed"] + totals["tab_error"],
                    totals["tab_walled"],
                    totals["tab_fresh"],
                    totals["tab_new"],
                    totals["tab_new"] / max(totals["tab_pages"], 1),
                )
                # Replies from the Replies tab are reported on their own line above, not as post-page replies.
                sent_replies_pages = totals["sent_replies"] - totals["tab_new"]
                fresh_replies_pages = totals["fresh_replies"] - totals["tab_fresh"]
                sent_top = totals["sent"] - totals["sent_replies"]
                fresh_top = totals["fresh"] - totals["fresh_replies"]
                LOGGER.info(
                    "yield: top-level fresh=%d new=%d (%.0f%%) from ~%d profile pages = %.2f new/page | "
                    "replies fresh=%d new=%d (%.0f%%) from %d reply pages = %.2f new/page | url_unverified=%d too_short=%d non_text=%d",
                    fresh_top,
                    sent_top,
                    100.0 * sent_top / max(fresh_top, 1),
                    totals["profile_pages"],
                    sent_top / max(totals["profile_pages"], 1),
                    fresh_replies_pages,
                    sent_replies_pages,
                    100.0 * sent_replies_pages / max(fresh_replies_pages, 1),
                    totals["reply_pages"],
                    sent_replies_pages / max(totals["reply_pages"], 1),
                    totals["url_unverified"],
                    totals["too_short"],
                    totals["non_text"],
                )
                age_parts = []
                for i, label in enumerate(AGE_LABELS):
                    new_n, known_n = totals[f"age_new_{i}"], totals[f"age_known_{i}"]
                    if new_n + known_n:
                        age_parts.append(f"{label}: {new_n}/{known_n} ({100.0 * new_n / (new_n + known_n):.0f}% new)")
                if age_parts:
                    LOGGER.info("item age (new/known to Exorde): %s", " | ".join(age_parts))
                if hot is not None:
                    LOGGER.info(
                        "hot posts: pages=%d new=%d (%.2f new/page) failed=%d | first opens=%d -> %.2f new/page, "
                        "repeat opens=%d -> %.2f new/page | tracked=%d due_now=%d added_from_tabs=%d",
                        totals["hot_pages"],
                        totals["hot_new"],
                        totals["hot_new"] / max(totals["hot_pages"], 1),
                        totals["hot_failed"],
                        totals["hot_first_pages"],
                        totals["hot_first_new"] / max(totals["hot_first_pages"], 1),
                        totals["hot_again_pages"],
                        totals["hot_again_new"] / max(totals["hot_again_pages"], 1),
                        len(hot),
                        hot.count_due(),
                        totals["hot_tab_added"],
                    )
                LOGGER.info("event loop lag: max=%.2fs this cycle", loop_lag["max"])
                loop_lag["max"] = 0.0
                LOGGER.info(
                    "timing per target: fetch=%.1fs dispatch_wait=%.1fs dispatch_run=%.1fs (dispatch_concurrency=%d)",
                    timing["fetch"] / max(timing["targets"], 1),
                    timing["dispatch_wait"] / max(timing["dispatches"], 1),
                    timing["dispatch_run"] / max(timing["dispatches"], 1),
                    int(cfg.get("dispatch_concurrency", 64)),
                )
                cycle_failed = delta.get("requests", 0) >= 100 and delta.get("transport_errors", 0) > 0.5 * delta.get("requests", 0)
                if cycle_failed:
                    LOGGER.info("auto budget: cycle skipped (most requests failed on the transport level)")
                if budget is not None and not cycle_failed:
                    message = budget.update(
                        totals["profile_pages"] + totals["tab_pages"],
                        totals["profile_new"] + totals["tab_new"],
                        totals["hot_first_new"],
                        totals["hot_again_pages"],
                        totals["hot_again_new"],
                        new_items=totals["to_send"] + totals["rate_limited"],
                        seconds=time.monotonic() - cycle_start,
                    )
                    if message:
                        LOGGER.info("auto budget: %s", message)
                if autotune:
                    cycle_seconds = max(time.monotonic() - cycle_start, 0.001)
                    message = _autotune(
                        tune,
                        lo=int(cfg.get("http_concurrency_min", 30)),
                        hi=int(cfg.get("http_concurrency_max", 110)),
                        rps=delta.get("requests", 0) / cycle_seconds,
                        block_ratio=0.0 if pool.rotating else delta.get("blocked", 0) / max(delta.get("requests", 0), 1),
                        ok_ratio=pool.health() if hasattr(pool, "health") else pool.available() / max(len(pool), 1),
                        ok_backoff=float(cfg.get("autotune_ok_backoff", 0.80)),
                        ok_raise=float(cfg.get("autotune_ok_raise", 0.92)),
                        block_backoff=float(cfg.get("autotune_block_backoff", 0.03)),
                        block_raise=float(cfg.get("autotune_block_raise", 0.01)),
                    )
                    if message:
                        LOGGER.info("autotune: %s", message)
                if delta.get("bytes_tab", 0) + delta.get("bytes_post", 0) + delta.get("bytes_profile", 0):
                    span = max(time.monotonic() - cycle_start, 0.001)
                    new_by_kind = {
                        "tab": totals["tab_new"], "post": totals["hot_new"], "profile": totals["profile_new"],
                    }
                    parts = []
                    for kind in ("tab", "post", "profile"):
                        nbytes, npages = delta.get(f"bytes_{kind}", 0), delta.get(f"pages_{kind}", 0)
                        parts.append(
                            "%s %d pages x %.0f KB = %.0f MB -> %.2f new/MB" % (
                                kind, npages, nbytes / max(npages, 1) / 1024, nbytes / 1e6, new_by_kind[kind] / max(nbytes / 1e6, 0.001),
                            )
                        )
                    total_mb = sum(delta.get(f"bytes_{k}", 0) for k in ("tab", "post", "profile")) / 1e6
                    LOGGER.info("traffic (decoded): %s | total %.0f MB = %.1f MB/s", " | ".join(parts), total_mb, total_mb / span)
                if totals["search_pages"]:
                    LOGGER.info(
                        "search: words=%d ok=%d failed=%d posts=%d new_to_send=%d added_to_hot=%d",
                        totals["search_pages"],
                        delta.get("search_ok", 0),
                        totals["search_failed"],
                        delta.get("search_posts", 0),
                        totals["search_new"],
                        totals["hot_search_added"],
                    )
                if delta.get("gql_tab_ok") or delta.get("gql_tab_fallback"):
                    LOGGER.info(
                        "graphql tabs: ok=%d, fallback_to_page=%d (no userID yet, hidden or rejected; hidden user=%d, skipped=%d, exits rested=%d, no free exit=%d), known userIDs=%d, hidden e.g. %s",
                        delta.get("gql_tab_ok", 0),
                        delta.get("gql_tab_fallback", 0),
                        delta.get("gql_tab_no_user", 0),
                        delta.get("gql_tab_skipped", 0),
                        delta.get("gql_tab_exit_rested", 0),
                        delta.get("gql_no_exit", 0),
                        len(client._user_ids),
                        ", ".join("@" + u for u in client._hidden_examples) or "-",
                    )
                    client._hidden_examples.clear()
                if delta.get("pages_gql") or delta.get("gql_boot") or delta.get("gql_fallback"):
                    LOGGER.info(
                        "graphql replies: pages=%d x %.0f KB, comments=%d, bootstrap=%d (%.0f KB each), rejected=%d, bad_answer=%d, fallback_to_page=%d",
                        delta.get("pages_gql", 0),
                        delta.get("bytes_gql", 0) / max(delta.get("pages_gql", 0), 1) / 1024,
                        delta.get("gql_comments", 0),
                        delta.get("gql_boot", 0),
                        delta.get("bytes_gql_boot", 0) / max(delta.get("gql_boot", 0), 1) / 1024,
                        delta.get("gql_rejected", 0),
                        delta.get("gql_bad_answer", 0),
                        delta.get("gql_fallback", 0),
                    )
                if client.status_kinds:
                    LOGGER.info(
                        "blocked/bad pages by status: %s",
                        " | ".join(f"{n}x {kind}" for kind, n in client.status_kinds.most_common(12)),
                    )
                if client.error_kinds:
                    LOGGER.info(
                        "transport errors by kind: %s",
                        " | ".join(f"{n}x {kind}" for kind, n in client.error_kinds.most_common(4)),
                    )

                # More targets already due -> go on right away; otherwise wait a bit.
                if registry.count_due() == 0:
                    base = cfg.get("poll_interval_seconds", 30)
                    jitter = base * cfg.get("poll_jitter_ratio", 0.25) * (2 * random.random() - 1)
                    await _sleep(stop_event, max(0.0, base + jitter - (time.monotonic() - cycle_start)))
        finally:
            for task in list(live):
                task.cancel()
            if live:
                await asyncio.gather(*live, return_exceptions=True)
            if profile_task is not None:
                profile_task.cancel()
            lag_task.cancel()
            if harvest_task is not None:
                harvest_task.cancel()
            if vpn_task is not None:
                vpn_task.cancel()
            set_url_check_poster(None)
            if vpn is not None:
                await vpn.close()
            client.close()
            client.save_user_ids_sync(user_ids_path)
            if discovery_on:
                registry.save(force=True)
            if hot is not None:
                hot.save(force=True)


async def _start_vpn(cfg: dict) -> VpnPool | None:
    """Start Xray for the nodes in vpn_nodes.txt. None = no nodes / not usable (caller falls back)."""
    nodes = load_nodes(_resolve(cfg.get("vpn_nodes_file", "vpn/nodes.txt")))
    endpoint = cfg.get("url_check_endpoint")
    if not nodes or not endpoint:
        return None
    vpn = VpnPool(
        nodes,
        base_port=int(cfg.get("vpn_base_port", 10800)),
        probe=make_vpn_probe(endpoint, float(cfg.get("vpn_probe_timeout_seconds", 8))),
        rebench_seconds=float(cfg.get("vpn_rebench_seconds", 600)),
    )
    try:
        await vpn.start()
        vpn.acquire()  # at least one node must answer the url-check
    except Exception as exc:
        LOGGER.error("vpn for url-check unavailable (%s), falling back to the proxy pool", exc)
        await vpn.close()
        return None
    return vpn


def _autotune(
    tune: dict,
    lo: int,
    hi: int,
    rps: float,
    block_ratio: float,
    ok_ratio: float,
    ok_backoff: float = 0.80,
    ok_raise: float = 0.92,
    block_backoff: float = 0.03,
    block_raise: float = 0.01,
) -> str | None:
    """Hill-climb the request concurrency once per cycle. Mutates `tune`, returns a log message or None.

    - proxies getting banned (many blocks / few healthy proxies) -> back off hard. The thresholds are configurable
      (autotune_*): with a handful of your own nodes a fifth of them resting after errors is normal, not a sick pool.
    - a raise that did not add >=5% req/s -> we hit a ceiling (CPU, link, provider): go back, hold
    - healthy and not at the ceiling -> try +15%
    """
    conc = tune["conc"]
    if block_ratio > block_backoff or ok_ratio < ok_backoff:
        tune.update(conc=max(lo, int(conc * 0.7)), prev_conc=None, hold=6)
        return f"backing off ({conc} -> {tune['conc']}): blocked={block_ratio:.1%} proxies_ok={ok_ratio:.0%}"
    if tune["prev_conc"] is not None:
        prev_conc, prev_rps = tune["prev_conc"], tune["prev_rps"]
        tune["prev_conc"] = None
        if rps < prev_rps * 1.05:
            tune.update(conc=prev_conc, hold=5)
            return f"ceiling reached: {conc} slots gave {rps:.0f} req/s vs {prev_rps:.0f} at {prev_conc}; back to {prev_conc}"
    if tune["hold"] > 0:
        tune["hold"] -= 1
        return None
    if block_ratio < block_raise and ok_ratio > ok_raise and conc < hi:
        tune.update(prev_conc=conc, prev_rps=rps, conc=min(hi, int(conc * 1.15) + 1))
        return f"raising {conc} -> {tune['conc']} (blocked={block_ratio:.1%} proxies_ok={ok_ratio:.0%}, {rps:.0f} req/s)"
    return None


async def _harvest_loop(pool: MixedPool, config_store: ConfigStore, stop_event: asyncio.Event) -> None:
    """Refresh the free-proxy list every `proxy_refresh_minutes` (config is re-read each time)."""
    from scraper.proxy_harvest import harvest

    while not stop_event.is_set():
        cfg = config_store.get()
        try:
            if cfg.get("proxy_sources"):
                found = await harvest(cfg)
                if found:
                    pool.update_static(found)
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.exception("proxy harvest failed")
        await _sleep(stop_event, max(5.0, float(cfg.get("proxy_refresh_minutes", 30))) * 60)


async def _vpn_loop(
    pool: MixedPool, config_store: ConfigStore, stop_event: asyncio.Event, url_nodes: UrlCheckNodes | None = None
) -> None:
    """Free vless nodes: refresh the list every `vpn_refresh_minutes`; each refresh uses its own port range so the
    old Xray keeps serving until the new list is in the pool."""
    from scraper.vpn_harvest import harvest_nodes, stop_xray, xray_tail

    current = None
    flip = 0
    try:
        while not stop_event.is_set():
            cfg = config_store.get()
            if cfg.get("vpn_sources") or os.getenv("VPN_SOURCES_EXTRA", "").strip():
                base = int(cfg.get("vpn_base_port", 12000)) + (flip % 2) * 1000
                try:
                    proxies, proc = await harvest_nodes(cfg, base)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    LOGGER.exception("vpn harvest failed")
                    proxies, proc = [], None
                if proxies:
                    pool.update_static(proxies, part="vpn")
                    if url_nodes is not None:
                        try:  # the harvest lists the nodes fastest first; probe the best few with the real url-check call
                            await url_nodes.refresh(proxies)
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            LOGGER.exception("url-check node selection failed")
                    previous, current = current, proc
                    flip += 1
                    stop_xray(previous)
            # Wait for the next refresh, but watch Xray: if it died, every vpn proxy is dead, so re-harvest at once.
            deadline = time.monotonic() + max(5.0, float(cfg.get("vpn_refresh_minutes", 60))) * 60
            while not stop_event.is_set() and time.monotonic() < deadline:
                await _sleep(stop_event, 20)
                if current is not None and current.returncode is not None:
                    LOGGER.warning("vpn: xray exited with %s, re-harvesting now. log: %s", current.returncode, xray_tail())
                    current = None
                    break
    finally:
        stop_xray(current)


async def _lag_monitor(lag: dict[str, float]) -> None:
    """Measures how late a 0.5 s sleep wakes up: a blocked event loop shows as lag (and as connect timeouts)."""
    while True:
        started = time.monotonic()
        await asyncio.sleep(0.5)
        lag["max"] = max(lag["max"], time.monotonic() - started - 0.5)


async def _sleep(stop_event: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass
