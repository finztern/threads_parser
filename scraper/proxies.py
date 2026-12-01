"""ProxyPool: rotating pool of HTTP/SOCKS proxies loaded from a text file.

Accepted line formats (one proxy per line, '#' comments and blanks ignored):
    http://user:pass@host:port
    socks4://host:port
    socks5://host:port
    socks5://user:pass@host:port
    user:pass@host:port          (treated as http://)
    host:port:user:pass          (treated as http://)
    host:port                    (treated as http://, without authentication)

The file itself is a secret: keep it out of git (see .gitignore).
"""
from __future__ import annotations

import os
import random
import time
from pathlib import Path

from scraper.constants import LOGGER


def normalize_proxy(line: str) -> str | None:
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    if "://" in line:
        return line
    if "@" in line:
        return "http://" + line
    parts = line.split(":")
    if len(parts) == 2:
        return f"http://{line}"
    if len(parts) == 4:
        host, port, user, password = parts
        return f"http://{user}:{password}@{host}:{port}"
    return None


def mask_proxy(proxy: str) -> str:
    """host:port only - never log credentials."""
    return proxy.rsplit("@", 1)[-1].split("://", 1)[-1]


def _curl_buffersize() -> int:
    """CURL_BUFFERSIZE (bytes, default 262144; 0 = libcurl default 16 KB). A page is ~1 MB: with 16 KB chunks curl calls the
    Python write callback ~60 times per page (profile: 485k callbacks, ~8 s of 65 s of the main thread in 90 s); 256 KB
    chunks cut that by an order of magnitude and the number of recv() calls with it."""
    try:
        return max(0, int(os.getenv("CURL_BUFFERSIZE", "262144")))
    except ValueError:
        return 262144


DIRECT = "direct://"


class DirectPool:
    """One pseudo exit "direct://" = the server's own address (used for queries that the proxy exits cannot do)."""

    def next(self) -> str:
        return DIRECT

    next_retry = next

    def ban(self, proxy: str, seconds: float = 0.0) -> None:
        pass

    def ok(self, proxy: str, latency: float | None = None) -> None:
        pass

    def source(self, proxy: str) -> str:
        return "direct"


def transport_options(proxy: str) -> tuple[dict, dict]:
    """(AsyncSession kwargs, request kwargs) for a pool entry: a proxy URL, or "ipv6://<address>"
    = no proxy, bind to that source address and resolve IPv6 only.
    """
    curl_options: dict = {}
    size = _curl_buffersize()
    if size:
        from curl_cffi.const import CurlOpt

        curl_options[CurlOpt.BUFFERSIZE] = size
    if proxy == DIRECT:  # no proxy: the server's own address
        return ({"curl_options": curl_options} if curl_options else {}), {}
    if proxy.startswith("ipv6://"):
        from curl_cffi.const import CurlOpt

        curl_options[CurlOpt.IPRESOLVE] = 2
        return {"interface": proxy[7:], "curl_options": curl_options}, {}
    session_opts = {"curl_options": curl_options} if curl_options else {}
    return session_opts, {"proxies": {"http": proxy, "https": proxy}}


class ProxyPool:
    def __init__(self, proxies: list[str], cooldown_seconds: float = 120.0) -> None:
        if not proxies:
            raise ValueError("proxy list is empty")
        self._proxies = list(dict.fromkeys(proxies))  # dedupe, keep order
        random.shuffle(self._proxies)
        self._idx = 0
        self._cooldown = cooldown_seconds
        self._banned_until: dict[str, float] = {}
        # Quality tracking (see next()/ok()/ban()): proxy -> [success EMA, latency EMA in seconds or None].
        self._stat: dict[str, list] = {}
        self._scoring = True
        self._streak: dict[str, int] = {}  # consecutive bans without a success in between
        self._max_factor = 1  # 1 = a ban always lasts the same; set_cooldown_backoff() raises it
        self._adaptive_timeout = False  # off until measured on real traffic: a too short timeout turns slow pages into bans

    def __len__(self) -> int:
        return len(self._proxies)

    @classmethod
    def from_file(cls, path: Path, cooldown_seconds: float = 120.0) -> "ProxyPool":
        if path.is_dir():
            raise FileNotFoundError(
                f"{path} is a directory - the proxies file is missing on the host "
                "(create it before starting; see proxies.txt.example)"
            )
        if not path.exists():
            raise FileNotFoundError(f"proxies file not found: {path} (see proxies.txt.example)")
        proxies: list[str] = []
        skipped = 0
        for raw in path.read_text(encoding="utf-8").splitlines():
            if not raw.strip() or raw.strip().startswith("#"):
                continue
            proxy = normalize_proxy(raw)
            if proxy:
                proxies.append(proxy)
            else:
                skipped += 1
        if skipped:
            LOGGER.warning("proxies file: %d unparseable line(s) skipped", skipped)
        return cls(proxies, cooldown_seconds)

    # --- quality scoring -------------------------------------------------------------------------
    # Throughput of the client is (request slots) / (time a slot is held). A free proxy that times out holds a
    # slot for the whole timeout and returns nothing, so blind round-robin spends most slots on the worst proxies.
    # next() therefore takes the better of two random proxies ("power of two choices"): quality wins, and no proxy
    # can get more than ~2x its fair share of the traffic (so a good exit is not burned by Threads' per-IP limits).
    _EMA_SUCCESS = 0.15  # weight of the newest outcome in the success rate
    _EMA_LATENCY = 0.2  # weight of the newest latency
    _DEFAULT_LATENCY = 1.5  # an unknown proxy is assumed to be average, so it gets tried

    def set_scoring(self, enabled: bool) -> None:
        """Hot-reloadable switch (config proxy_scoring). False = the old plain round-robin."""
        self._scoring = bool(enabled)

    def set_cooldown_backoff(self, max_factor: int) -> None:
        """A proxy that fails again right after its rest is rested 2x, 4x ... longer, up to `max_factor` x the base
        cooldown, until it succeeds once. Chronically bad exits then waste fewer requests, and a short base cooldown
        is safe. 1 = the old fixed cooldown (config proxy_cooldown_max_factor)."""
        self._max_factor = max(1, int(max_factor))

    def set_adaptive_timeout(self, enabled: bool) -> None:
        """Hot-reloadable switch (config proxy_adaptive_timeout) for timeout_for()."""
        self._adaptive_timeout = bool(enabled)

    def _score(self, proxy: str) -> float:
        stat = self._stat.get(proxy)
        if stat is None:
            return 1.0 / (0.3 + self._DEFAULT_LATENCY)
        latency = stat[1] if stat[1] is not None else self._DEFAULT_LATENCY
        return stat[0] / (0.3 + latency)

    def _record(self, proxy: str, success: bool, latency: float | None = None) -> None:
        stat = self._stat.get(proxy)
        if stat is None:
            stat = self._stat[proxy] = [1.0, None]
        stat[0] += self._EMA_SUCCESS * ((1.0 if success else 0.0) - stat[0])
        if success and latency is not None and latency > 0:
            stat[1] = latency if stat[1] is None else stat[1] + self._EMA_LATENCY * (latency - stat[1])

    def timeout_for(self, proxy: str, cap: float, floor: float = 5.0) -> float:
        """Request timeout for this proxy: 3x its typical latency, never above `cap` (the configured timeout) and
        never below `floor`. A proxy that is usually fast but hangs now frees its slot sooner. Only with
        proxy_adaptive_timeout; otherwise (and for proxies without history) the configured timeout."""
        stat = self._stat.get(proxy)
        if not self._adaptive_timeout or stat is None or stat[1] is None:
            return cap
        return min(cap, max(floor, 3.0 * stat[1]))

    def quality_summary(self) -> tuple[int, float, float]:
        """(proxies with data, median latency of those, share of them with success rate < 0.5) for the log."""
        latencies = sorted(s[1] for s in self._stat.values() if s[1] is not None)
        total = len(self._stat)
        if not total:
            return 0, 0.0, 0.0
        median = latencies[len(latencies) // 2] if latencies else 0.0
        return total, median, sum(1 for s in self._stat.values() if s[0] < 0.5) / total

    def next(self) -> str:
        """Better of two random available proxies; plain round-robin if scoring is off or the pool is small."""
        now = time.monotonic()
        n = len(self._proxies)
        if self._scoring and n > 2:
            first = second = None
            for _ in range(8):  # a few draws are enough unless most of the pool is cooling down
                proxy = self._proxies[random.randrange(n)]
                if self._banned_until.get(proxy, 0.0) > now:
                    continue
                if first is None:
                    first = proxy
                elif proxy != first:
                    second = proxy
                    break
            if first is not None:
                if second is None:
                    return first
                return first if self._score(first) >= self._score(second) else second
        for _ in range(n):
            proxy = self._proxies[self._idx % n]
            self._idx += 1
            if self._banned_until.get(proxy, 0.0) <= now:
                return proxy
        # Everything is cooling down: keep rotating instead of hammering a single proxy.
        proxy = self._proxies[self._idx % n]
        self._idx += 1
        return proxy

    def ban(self, proxy: str, seconds: float | None = None) -> None:
        streak = self._streak.get(proxy, 0) + 1
        self._streak[proxy] = streak
        factor = min(2 ** (streak - 1), self._max_factor)
        self._banned_until[proxy] = time.monotonic() + (seconds if seconds is not None else self._cooldown) * factor
        self._record(proxy, False)

    def available(self) -> int:
        now = time.monotonic()
        return sum(1 for p in self._proxies if self._banned_until.get(p, 0.0) <= now)

    # A rotating pool (Tor) gets a fresh exit IP per request, so a blocked answer says nothing
    # about the next one; the autotune must not back off because of it.
    rotating = False

    def ok(self, proxy: str, latency: float | None = None) -> None:
        """A request through `proxy` returned a good page after `latency` seconds."""
        self._streak.pop(proxy, None)
        self._record(proxy, True, latency)
