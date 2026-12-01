"""MixedPool: Tor circuits plus a list of static proxies, picked per request by share.

`static_share` of the requests go to the static proxies (proxies.txt), the rest to Tor. A blocked or dead
static proxy is cooled down by ProxyPool; if all of them cool down, the request falls back to Tor.
"""
from __future__ import annotations

import random

from scraper.proxies import ProxyPool
from scraper.tor_pool import TorPool


class MixedPool:
    rotating = True  # same as Tor: a blocked answer says nothing about the next request

    def __init__(self, tor: TorPool | None, static: ProxyPool | None, static_share: float = 0.4, cooldown: float = 120.0) -> None:
        self._tor = tor
        self._static = static
        self._cooldown = cooldown
        self._parts: dict[str, list[str]] = {"proxies": list(static._proxies)} if static else {}  # noqa: SLF001
        self._static_set: set[str] = set(static._proxies) if static else set()  # noqa: SLF001 - same package
        self._share = min(1.0, max(0.0, static_share))
        self._scoring = True
        self._adaptive_timeout = False
        self._max_factor = 1

    def __len__(self) -> int:
        return (len(self._tor) if self._tor else 0) + (len(self._static) if self._static else 0)

    def update_static(self, proxies: list[str], part: str = "proxies") -> None:
        """Replace one part of the static list ("proxies" = harvested free proxies, "vpn" = local Xray nodes);
        cool-downs of proxies that stay are kept."""
        if not proxies:
            return
        self._parts[part] = list(proxies)
        combined = list(dict.fromkeys(p for lst in self._parts.values() for p in lst))
        fresh = ProxyPool(combined, self._cooldown)
        if self._static:
            for proxy in fresh._proxies:  # noqa: SLF001
                until = self._static._banned_until.get(proxy)  # noqa: SLF001
                if until:
                    fresh._banned_until[proxy] = until  # noqa: SLF001
        if self._static:
            for proxy in fresh._proxies:  # noqa: SLF001
                stat = self._static._stat.get(proxy)  # noqa: SLF001 - keep the quality history of proxies that stay
                if stat is not None:
                    fresh._stat[proxy] = stat  # noqa: SLF001
                streak = self._static._streak.get(proxy)  # noqa: SLF001
                if streak:
                    fresh._streak[proxy] = streak  # noqa: SLF001
        fresh.set_scoring(self._scoring)
        fresh.set_adaptive_timeout(self._adaptive_timeout)
        fresh.set_cooldown_backoff(self._max_factor)
        self._static, self._static_set = fresh, set(fresh._proxies)  # noqa: SLF001

    def set_share(self, share: float) -> None:
        self._share = min(1.0, max(0.0, share))

    def next(self) -> str:
        if self._tor is None:
            return self._static_only()
        if self._static and self._share > 0 and random.random() < self._share and self._static.available() > 0:
            return self._static.next()
        return self._tor.next()

    def _static_only(self) -> str:
        """No Tor (home mode): every request goes through the static/VPN list; before the first harvest it is empty."""
        if not self._static:
            raise RuntimeError("no proxies yet (the VPN list is still being built)")
        return self._static.next()

    def next_retry(self) -> str:
        """A retry after a failed attempt: static proxies are much cleaner than Tor exits, so prefer them."""
        if self._tor is None:
            return self._static_only()
        if self._static and self._static.available() > 0 and random.random() < max(self._share, 0.8):
            return self._static.next()
        return self._tor.next()

    def source(self, proxy: str) -> str:
        if proxy in self._static_set:
            return "vpn" if proxy.startswith("socks5h://127.0.0.1:") else "static"
        return "tor"

    def _owner(self, proxy: str):
        return self._static if proxy in self._static_set or self._tor is None else self._tor

    def ban(self, proxy: str, seconds: float | None = None) -> None:
        if proxy in self._static_set:
            # A free proxy that failed is rested a few minutes (not 10): good ones time out now and then too.
            seconds = max(180.0, seconds if seconds is not None else self._cooldown)
        self._owner(proxy).ban(proxy, seconds)

    def ok(self, proxy: str, latency: float | None = None) -> None:
        self._owner(proxy).ok(proxy, latency)

    def set_scoring(self, enabled: bool) -> None:
        """Quality-based choice among the static proxies (config proxy_scoring)."""
        self._scoring = bool(enabled)
        if self._static:
            self._static.set_scoring(enabled)

    def set_cooldown_backoff(self, max_factor: int) -> None:
        self._max_factor = max(1, int(max_factor))
        if self._static:
            self._static.set_cooldown_backoff(max_factor)

    def set_adaptive_timeout(self, enabled: bool) -> None:
        self._adaptive_timeout = bool(enabled)
        if self._static:
            self._static.set_adaptive_timeout(enabled)

    def timeout_for(self, proxy: str, cap: float) -> float:
        """Adaptive request timeout of a static proxy; Tor exits keep the configured one."""
        if proxy in self._static_set and self._static:
            return self._static.timeout_for(proxy, cap)
        return cap

    def quality_summary(self) -> tuple[int, float, float]:
        return self._static.quality_summary() if self._static else (0, 0.0, 0.0)

    def static_counts(self) -> tuple[int, int]:
        """(available, total) free proxies."""
        return (self._static.available(), len(self._static)) if self._static else (0, 0)

    def health(self) -> float:
        """Share of healthy Tor instances. Banned free proxies are normal churn and must not look like a sick pool."""
        if self._tor is None:
            return self._static.available() / max(len(self._static), 1) if self._static else 0.0
        return self._tor.available() / max(len(self._tor), 1)

    def available(self) -> int:
        return (self._tor.available() if self._tor else 0) + (self._static.available() if self._static else 0)
