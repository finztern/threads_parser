"""url-check through the fastest VPN nodes (config: url_check_mode: vpn).

The nodes come from the same subscription harvest that feeds the parsing pool, so they stay in the pool and keep
parsing too; this module only picks the `url_check_vpn_nodes` fastest ones *for the url-check API itself* (a real
probe request per candidate) and sends the url-check batches through them: best of two random nodes, a failed node
rests for `url_check_vpn_cooldown_seconds`, so no single node is a single point of failure.

When no node works (or every one is resting) the check goes straight from this host if
`url_check_vpn_fallback_host` is true (default), otherwise it fails closed: nothing unverified is ever sent.
"""
from __future__ import annotations

import asyncio
import ipaddress
import statistics
import time
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlsplit

from curl_cffi.requests import AsyncSession

from scraper.constants import LOGGER
from scraper.proxies import ProxyPool, mask_proxy, transport_options

PROBE_URLS = ["https://www.threads.com/"]  # one harmless url: the answer only has to be a valid 200 JSON list

Probe = Callable[[str], Awaitable["float | None"]]  # proxy -> latency in seconds, None = unusable


def resolve_url_check_mode(cfg: dict) -> str:
    """'host' | 'vpn' | 'legacy'. url_check_mode wins; without it the old url_check_direct decides."""
    mode = str(cfg.get("url_check_mode", "") or "").strip().lower()
    if mode in ("host", "vpn"):
        return mode
    if mode in ("legacy", "pool"):
        return "legacy"
    if mode:
        LOGGER.warning("url_check_mode: %r is not host|vpn|legacy, using url_check_direct instead", mode)
    return "host" if cfg.get("url_check_direct", True) else "legacy"


def endpoint_is_local(endpoint: str) -> bool:
    """True when the url-check API lives on this host or LAN: VPN nodes cannot reach it (a mock collector, say)."""
    host = (urlsplit(str(endpoint)).hostname or "").lower()
    if not host or host == "localhost" or host.endswith(".local"):
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback or address.is_private or address.is_link_local


class UrlCheckNodes:
    def __init__(
        self,
        endpoint: str,
        nodes: int = 10,
        timeout: float = 10.0,
        probe_factor: int = 3,
        fallback_host: bool = True,
        cooldown_seconds: float = 60.0,
        impersonate: str | None = None,
        probe: Probe | None = None,
    ) -> None:
        self._endpoint = endpoint
        self._want = max(1, int(nodes))
        self._timeout = float(timeout)
        self._probe_factor = max(1, int(probe_factor))
        self._fallback_host = bool(fallback_host)
        self._cooldown = float(cooldown_seconds)
        self._impersonate = impersonate
        self._probe = probe or self._probe_via_proxy
        self._pool: ProxyPool | None = None
        self._host_warned = False

    # --- selection -------------------------------------------------------------------------------------
    async def _probe_via_proxy(self, proxy: str) -> float | None:
        started = time.monotonic()
        try:
            data = await self._post(proxy, self._endpoint, PROBE_URLS, self._timeout)
        except Exception:
            return None
        return time.monotonic() - started if isinstance(data, list) else None

    async def refresh(self, candidates: list[str]) -> int:
        """Probe the first candidates (the harvest lists them fastest first) with the real url-check call and keep
        the `nodes` fastest that answered. Returns how many nodes are in use (0 = none worked)."""
        pick = list(dict.fromkeys(candidates))[: self._want * self._probe_factor]
        if not pick:
            self._pool = None
            return 0
        sem = asyncio.Semaphore(10)

        async def run(proxy: str) -> float | None:
            async with sem:
                return await self._probe(proxy)

        latencies = await asyncio.gather(*(run(p) for p in pick), return_exceptions=True)
        good = sorted((lat, p) for lat, p in zip(latencies, pick) if isinstance(lat, float))[: self._want]
        if not good:
            self._pool = None
            LOGGER.warning(
                "url-check: none of %d VPN nodes answered the url-check API; %s",
                len(pick), "using this host meanwhile" if self._fallback_host else "nothing is sent until one does",
            )
            return 0
        pool = ProxyPool([p for _, p in good], cooldown_seconds=self._cooldown)
        for lat, proxy in good:
            pool.ok(proxy, lat)  # seeds the quality scores with the measured latency
        self._pool = pool
        self._host_warned = False
        LOGGER.info(
            "url-check: through %d VPN nodes (fastest of %d probed, median %.1fs, best %.1fs)",
            len(good), len(pick), statistics.median(lat for lat, _ in good), good[0][0],
        )
        return len(good)

    @property
    def active_nodes(self) -> int:
        return self._pool.available() if self._pool is not None else 0

    # --- sending ---------------------------------------------------------------------------------------
    async def _post(self, proxy: str | None, endpoint: str, urls: list[str], timeout: float) -> Any:
        session_opts, request_opts = transport_options(proxy) if proxy else ({}, {})
        async with AsyncSession(impersonate=self._impersonate, timeout=timeout, **session_opts) as session:
            response = await session.post(endpoint, json={"urls": urls}, **request_opts)
        if response.status_code != 200:
            where = mask_proxy(proxy) if proxy else "this host"
            raise RuntimeError(f"url-check via {where} answered HTTP {response.status_code}")
        return response.json()

    def poster(self):
        """The poster for pipeline.set_url_check_poster()."""

        async def post(endpoint: str, urls: list[str], timeout: float) -> Any:
            pool = self._pool
            if pool is None or pool.available() == 0:
                if not self._fallback_host:
                    raise RuntimeError("url-check: no VPN node available (url_check_vpn_fallback_host is off)")
                if not self._host_warned:
                    self._host_warned = True
                    LOGGER.warning("url-check: no VPN node available right now, using this host until one is back")
                return await self._post(None, endpoint, urls, timeout)
            proxy = pool.next()
            started = time.monotonic()
            try:
                data = await self._post(proxy, endpoint, urls, timeout)
            except Exception:
                pool.ban(proxy, self._cooldown)
                raise
            self._host_warned = False
            pool.ok(proxy, time.monotonic() - started)
            return data

        return post
