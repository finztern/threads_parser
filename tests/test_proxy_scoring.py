"""Tests for quality-based proxy choice. Run: python3 -m unittest discover -s tests -v

The simulation is a MODEL, not a measurement of real traffic. It uses the real pool code, a fake clock, 50 requests
per second, a 180 s ban after every failure (what MixedPool does to static proxies) and a 12 s slot hold for a failure
that hangs until the timeout. The metric is good pages per request-slot-second, the quantity that limits throughput
when the slots (http_concurrency) are the bottleneck. It does not model CPU limits of the main thread.

Findings the tests pin down: no effect (and no harm) when all proxies are alike; a gain when latencies differ;
no proxy gets more than about twice its share of the *available* proxies.
"""
import os
import random
import statistics
import sys
import unittest
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scraper import proxies as proxies_module  # noqa: E402
from scraper.mixed_pool import MixedPool  # noqa: E402
from scraper.proxies import ProxyPool  # noqa: E402


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def make_world(n, mix, seed=1):
    """proxy -> (success probability, latency of a good answer). mix: (name, share, success, latency lo, hi)."""
    rng = random.Random(seed)
    world = {}
    for i in range(n):
        r, acc = rng.random(), 0.0
        for name, share, success, lo, hi in mix:
            acc += share
            if r < acc:
                world[f"http://{name}{i}:1"] = (success, rng.uniform(lo, hi))
                break
    return world


def simulate(world, scoring, adaptive_timeout=False, rps=50, seconds=600, ban=180.0, cap=12.0, seed=7):
    clock = FakeClock()
    real_monotonic = proxies_module.time.monotonic
    proxies_module.time.monotonic = clock
    try:
        rng = random.Random(seed)
        pool = ProxyPool(list(world), cooldown_seconds=ban)
        pool.set_scoring(scoring)
        pool.set_adaptive_timeout(adaptive_timeout)
        held = good = 0.0
        used = Counter()
        available = []
        total = int(rps * seconds)
        for i in range(total):
            clock.now += 1.0 / rps
            if i % 500 == 0:
                available.append(pool.available() / len(world))
            proxy = pool.next()
            used[proxy] += 1
            success, latency = world[proxy]
            if rng.random() < success:
                held += latency
                good += 1
                pool.ok(proxy, latency)
            else:
                held += pool.timeout_for(proxy, cap)  # the failure hangs until the (maybe adaptive) timeout
                pool.ban(proxy, ban)
        top_vs_available = max(used.values()) / total * len(world) * statistics.mean(available)
        return good / held, top_vs_available
    finally:
        proxies_module.time.monotonic = real_monotonic


FAST_AND_SLOW = (650, [("fast", 0.4, 0.98, 0.4, 1.0), ("slow", 0.4, 0.93, 1.5, 3.5), ("bad", 0.2, 0.4, 4.0, 8.0)])
LATENCY_SPREAD = (650, [("any", 1.0, 0.97, 0.4, 4.0)])
UNIFORM = (650, [("same", 1.0, 0.95, 1.0, 1.2)])


class ScoringModel(unittest.TestCase):
    def test_uniform_proxies_no_effect(self):
        world = make_world(*UNIFORM)
        base, _ = simulate(world, False)
        scored, _ = simulate(world, True)
        print(f"\n  uniform:        round-robin {base:.3f} -> scoring {scored:.3f} pages/slot-s ({scored / base:.2f}x)")
        self.assertGreater(scored / base, 0.97)  # must not hurt
        self.assertLess(scored / base, 1.05)  # and there is nothing to gain

    def test_gain_when_latencies_differ(self):
        for label, spec in (("fast+slow mix", FAST_AND_SLOW), ("latency spread", LATENCY_SPREAD)):
            world = make_world(*spec)
            base, _ = simulate(world, False)
            scored, _ = simulate(world, True)
            print(f"\n  {label:15s} round-robin {base:.3f} -> scoring {scored:.3f} pages/slot-s ({scored / base:.2f}x)")
            self.assertGreater(scored / base, 1.08)

    def test_adaptive_timeout_adds_on_top(self):
        world = make_world(*FAST_AND_SLOW)
        select_only, _ = simulate(world, True, adaptive_timeout=False)
        both, _ = simulate(world, True, adaptive_timeout=True)
        print(f"\n  adaptive timeout on top of scoring: {both / select_only:.2f}x (model assumes every failure hangs)")
        self.assertGreater(both, select_only)

    def test_no_exit_gets_more_than_about_twice_its_share_of_available(self):
        world = make_world(*LATENCY_SPREAD)
        _, top = simulate(world, True)
        print(f"\n  busiest proxy: {top:.2f}x its share of the available proxies")
        self.assertLess(top, 2.6)


class Behaviour(unittest.TestCase):
    def test_scoring_off_is_round_robin(self):
        pool = ProxyPool([f"http://p{i}:1" for i in range(5)])
        pool.set_scoring(False)
        order = [pool.next() for _ in range(10)]
        self.assertEqual(order[:5], order[5:])
        self.assertEqual(len(set(order[:5])), 5)

    def test_banned_proxies_are_skipped(self):
        pool = ProxyPool([f"http://p{i}:1" for i in range(50)])
        banned = set(list(pool._proxies)[:40])
        for p in banned:
            pool.ban(p, 300.0)
        picks = {pool.next() for _ in range(300)}
        self.assertTrue(picks.isdisjoint(banned))

    def test_everything_banned_still_returns_a_proxy(self):
        pool = ProxyPool([f"http://p{i}:1" for i in range(10)])
        for p in list(pool._proxies):
            pool.ban(p, 300.0)
        self.assertIn(pool.next(), pool._proxies)

    def test_small_pools_work(self):
        for n in (1, 2, 3):
            pool = ProxyPool([f"http://p{i}:1" for i in range(n)])
            self.assertIn(pool.next(), pool._proxies)

    def test_timeout_is_adaptive_and_capped(self):
        pool = ProxyPool(["http://a:1", "http://b:1", "http://c:1"])
        for _ in range(30):
            pool.ok("http://a:1", 0.5)
        self.assertEqual(pool.timeout_for("http://a:1", 12.0), 12.0)  # off by default
        pool.set_adaptive_timeout(True)
        self.assertEqual(pool.timeout_for("http://zzz:1", 12.0), 12.0)  # unknown: configured value
        self.assertEqual(pool.timeout_for("http://a:1", 12.0), 5.0)  # floor
        for _ in range(30):
            pool.ok("http://b:1", 3.0)
        self.assertAlmostEqual(pool.timeout_for("http://b:1", 12.0), 9.0, delta=0.5)
        for _ in range(30):
            pool.ok("http://c:1", 9.0)
        self.assertEqual(pool.timeout_for("http://c:1", 12.0), 12.0)  # cap
        pool.set_adaptive_timeout(False)
        self.assertEqual(pool.timeout_for("http://a:1", 12.0), 12.0)

    def test_ok_without_latency_still_works(self):
        pool = ProxyPool(["http://a:1", "http://b:1", "http://c:1"])
        pool.ok("http://a:1")
        pool.ok("http://a:1", None)


class MixedPoolCompat(unittest.TestCase):
    def test_static_only_mixed_pool(self):
        static = ProxyPool([f"http://p{i}:1" for i in range(20)])
        mixed = MixedPool(None, static, 1.0)
        proxy = mixed.next()
        for _ in range(20):
            mixed.ok(proxy, 0.7)
        self.assertEqual(mixed.timeout_for(proxy, 12.0), 12.0)  # adaptive timeout is off by default
        mixed.set_adaptive_timeout(True)
        self.assertEqual(mixed.timeout_for(proxy, 12.0), 5.0)
        self.assertGreaterEqual(mixed.quality_summary()[0], 1)

    def test_update_static_keeps_history_and_switch(self):
        static = ProxyPool([f"http://p{i}:1" for i in range(10)])
        mixed = MixedPool(None, static, 1.0)
        mixed.set_scoring(False)
        mixed.set_adaptive_timeout(True)
        for _ in range(20):
            mixed.ok("http://p1:1", 0.4)
        mixed.update_static([f"http://p{i}:1" for i in range(5, 15)] + ["http://p1:1"])
        self.assertIn("http://p1:1", mixed._static._stat)
        self.assertFalse(mixed._static._scoring)
        self.assertTrue(mixed._static._adaptive_timeout)

    def test_tor_and_direct_accept_latency(self):
        from scraper.proxies import DirectPool
        from scraper.tor_pool import TorPool

        tor = TorPool("tor", 9050, 3)
        proxy = tor.next()
        tor.ok(proxy, 1.2)
        DirectPool().ok("direct://", 1.0)
        mixed = MixedPool(tor, ProxyPool([f"http://p{i}:1" for i in range(5)]), 0.0)
        tor_proxy = mixed.next()
        mixed.ok(tor_proxy, 2.0)
        self.assertEqual(mixed.timeout_for(tor_proxy, 20.0), 20.0)  # Tor keeps the configured timeout


if __name__ == "__main__":
    unittest.main()
