"""Tests for url-check through the fastest VPN nodes. Run: python3 -m unittest discover -s tests -v"""
import asyncio
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scraper.url_check_nodes import UrlCheckNodes, endpoint_is_local, resolve_url_check_mode  # noqa: E402

NODES = [f"socks5h://127.0.0.1:{12000 + i}" for i in range(30)]


def make(latencies: dict, **kwargs) -> UrlCheckNodes:
    """UrlCheckNodes with a fake probe and a fake network (_post)."""

    async def probe(proxy):
        return latencies.get(proxy)

    nodes = UrlCheckNodes("https://url-check.example/v1/check", probe=probe, **kwargs)
    nodes.calls = []
    nodes.broken = set()

    async def fake_post(proxy, endpoint, urls, timeout):
        nodes.calls.append(proxy)
        if proxy in nodes.broken:
            raise RuntimeError("node down")
        return []

    nodes._post = fake_post
    return nodes


class Selection(unittest.TestCase):
    def test_keeps_the_fastest_ten_of_the_probed_candidates(self):
        lat = {p: 5.0 - i * 0.1 for i, p in enumerate(NODES)}  # later nodes are faster
        nodes = make(lat, nodes=10)
        # candidates are probed in the order given (fastest-by-threads first); only the first 3x10 are probed
        used = asyncio.run(nodes.refresh(NODES))
        self.assertEqual(used, 10)
        self.assertEqual(set(nodes._pool._proxies), set(sorted(NODES[:30], key=lambda p: lat[p])[:10]))

    def test_dead_nodes_are_skipped_and_fewer_than_wanted_is_fine(self):
        lat = {NODES[1]: 0.8, NODES[2]: 0.5, NODES[7]: 1.1}
        nodes = make(lat, nodes=10)
        self.assertEqual(asyncio.run(nodes.refresh(NODES)), 3)
        self.assertEqual(set(nodes._pool._proxies), {NODES[1], NODES[2], NODES[7]})

    def test_no_working_node(self):
        nodes = make({}, nodes=10)
        self.assertEqual(asyncio.run(nodes.refresh(NODES)), 0)
        self.assertIsNone(nodes._pool)
        self.assertEqual(asyncio.run(nodes.refresh([])), 0)


class Sending(unittest.TestCase):
    def setUp(self):
        self.nodes = make({p: 0.5 + i * 0.01 for i, p in enumerate(NODES[:10])}, nodes=10)
        asyncio.run(self.nodes.refresh(NODES[:10]))

    def test_uses_only_selected_nodes_and_spreads_load(self):
        post = self.nodes.poster()

        async def go():
            for _ in range(300):
                await post("https://e", ["u"], 5.0)

        asyncio.run(go())
        used = set(self.nodes.calls)
        self.assertTrue(used <= set(NODES[:10]))
        self.assertGreaterEqual(len(used), 8)  # not a single node

    def test_failing_node_rests_and_others_keep_working(self):
        post = self.nodes.poster()
        dead = NODES[0]
        self.nodes.broken.add(dead)

        async def go():
            ok = fail = 0
            for _ in range(200):
                try:
                    await post("https://e", ["u"], 5.0)
                    ok += 1
                except RuntimeError:
                    fail += 1
            return ok, fail

        ok, fail = asyncio.run(go())
        self.assertLessEqual(fail, 1)  # one failure bans the node for 60 s
        self.assertGreater(ok, 190)
        self.assertEqual(self.nodes.calls.count(dead), 1)

    def test_all_nodes_down_falls_back_to_host(self):
        post = self.nodes.poster()
        for proxy in list(self.nodes._pool._proxies):
            self.nodes._pool.ban(proxy, 300.0)
        asyncio.run(post("https://e", ["u"], 5.0))
        self.assertEqual(self.nodes.calls[-1], None)  # None = this host

    def test_no_fallback_fails_closed(self):
        nodes = make({}, nodes=10, fallback_host=False)
        asyncio.run(nodes.refresh(NODES))
        with self.assertRaises(RuntimeError):
            asyncio.run(nodes.poster()("https://e", ["u"], 5.0))
        self.assertEqual(nodes.calls, [])  # nothing left this machine unproxied

    def test_before_first_refresh_uses_host(self):
        nodes = make({}, nodes=10)
        asyncio.run(nodes.poster()("https://e", ["u"], 5.0))
        self.assertEqual(nodes.calls, [None])


class Config(unittest.TestCase):
    def test_mode_resolution(self):
        self.assertEqual(resolve_url_check_mode({}), "host")
        self.assertEqual(resolve_url_check_mode({"url_check_direct": False}), "legacy")
        self.assertEqual(resolve_url_check_mode({"url_check_mode": "vpn"}), "vpn")
        self.assertEqual(resolve_url_check_mode({"url_check_mode": "VPN ", "url_check_direct": True}), "vpn")
        self.assertEqual(resolve_url_check_mode({"url_check_mode": "host", "url_check_direct": False}), "host")
        self.assertEqual(resolve_url_check_mode({"url_check_mode": "pool"}), "legacy")
        self.assertEqual(resolve_url_check_mode({"url_check_mode": "nonsense", "url_check_direct": False}), "legacy")

    def test_local_endpoints_are_detected(self):
        for url in ("http://127.0.0.1:9000/v1/check", "http://localhost:9000/x", "http://192.168.1.5/x", "http://10.0.0.2/x", "http://nas.local/x"):
            self.assertTrue(endpoint_is_local(url), url)
        for url in ("https://url-check.exorde.network/v1/check", "http://8.8.8.8/x"):
            self.assertFalse(endpoint_is_local(url), url)


if __name__ == "__main__":
    unittest.main()
