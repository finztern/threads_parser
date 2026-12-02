"""Tests for the Replies-tab variants, the probe, autotune thresholds and the growing cooldown.
Run: python3 -m unittest discover -s tests -v"""
import asyncio
import json
import os
import sys
import unittest
from collections import Counter
from pathlib import Path
from urllib.parse import parse_qs

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))

from scraper import proxies as proxies_module  # noqa: E402
from scraper.http_client import ThreadsHttpClient  # noqa: E402
from scraper.http_worker import _autotune  # noqa: E402
from scraper.mixed_pool import MixedPool  # noqa: E402
from scraper.proxies import ProxyPool  # noqa: E402
from scraper.threads_graphql import (  # noqa: E402
    TAB_DOC_ID,
    TAB_DOC_ID_BROWSER,
    TAB_RELAY_FLAGS,
    TAB_RELAY_FLAGS_BROWSER,
    TAB_VARIANTS,
    build_tab_request,
)


def request(variant):
    body, headers = build_tab_request("LSDTOKEN123", "https://www.threads.com/@x/replies", "42", 5, variant)
    form = {k: v[0] for k, v in parse_qs(body).items()}
    return form, json.loads(form["variables"]), headers


class Variants(unittest.TestCase):
    def test_variants_are_cumulative(self):
        ours, doc, flags, full = (request(v) for v in TAB_VARIANTS)
        self.assertEqual(ours[0]["doc_id"], TAB_DOC_ID)
        for form, _vars, _hdr in (doc, flags, full):
            self.assertEqual(form["doc_id"], TAB_DOC_ID_BROWSER)
        relay = lambda v: {k: x for k, x in v.items() if k.startswith("__relay_internal__")}  # noqa: E731
        self.assertEqual(relay(ours[1]), TAB_RELAY_FLAGS)
        self.assertEqual(relay(doc[1]), TAB_RELAY_FLAGS)
        self.assertEqual(relay(flags[1]), TAB_RELAY_FLAGS_BROWSER)
        self.assertEqual(relay(full[1]), TAB_RELAY_FLAGS_BROWSER)
        self.assertGreater(len(TAB_RELAY_FLAGS_BROWSER), len(TAB_RELAY_FLAGS))
        self.assertTrue(set(TAB_RELAY_FLAGS) <= set(TAB_RELAY_FLAGS_BROWSER))
        self.assertNotIn("jazoest", flags[0])
        self.assertNotIn("X-Root-Field-Name", flags[2])

    def test_full_adds_the_web_client_fields(self):
        form, variables, headers = request("full")
        self.assertEqual(form["jazoest"], "2" + str(sum(ord(c) for c in "LSDTOKEN123")))
        for key in ("__hs", "__rev", "__spin_r", "__spin_b", "__spin_t", "dpr", "__ccg"):
            self.assertIn(key, form)
        for key in ("X-Bloks-Version-Id", "X-Root-Field-Name", "X-Logged-Out-Threads-Migrated-Request"):
            self.assertIn(key, headers)
        self.assertEqual(variables["userID"], "42")
        self.assertEqual(variables["first"], 5)
        self.assertEqual(headers["X-FB-LSD"], "LSDTOKEN123")

    def test_unknown_variant_means_ours(self):
        self.assertEqual(request("nonsense")[0]["doc_id"], TAB_DOC_ID)

    def test_client_uses_its_variant_and_forgets_hidden_users_on_change(self):
        pool = MixedPool(None, ProxyPool([f"http://10.0.0.{i}:80" for i in range(5)]), 1.0)
        client = ThreadsHttpClient(pool, timeout=20.0, attempts=3, parse_workers=None, static_timeout=12.0)
        client._user_ids["bob"] = "5"
        seen = []

        async def fake_request(proxy, make, timeout):
            _url, body, _headers = make("LSD")
            seen.append(parse_qs(body)["doc_id"][0])
            return b'{"data":{"mediaData":{"edges":[]}}}'

        client._gql_request = fake_request

        async def go():
            await client.fetch_user_replies_gql("bob")
            client._gql_tab_skip["bob"] = 10**12
            client.set_tab_variant("ours")  # same variant: nothing changes
            self.assertIn("bob", client._gql_tab_skip)
            client.set_tab_variant("doc")
            self.assertNotIn("bob", client._gql_tab_skip)
            await client.fetch_user_replies_gql("bob")

        asyncio.run(go())
        self.assertEqual(seen, [TAB_DOC_ID, TAB_DOC_ID_BROWSER])
        client.close()


class Probe(unittest.TestCase):
    def test_probe_table_and_summary(self):
        import probe_tab

        class FakeClient:
            def __init__(self):
                self._tab_gql = True
                self._tab_first = 5
                self._user_ids = {}
                self.stats = Counter()
                self.variant = "ours"

            def set_tab_variant(self, v):
                self.variant = v

            async def fetch_user_replies(self, name):
                if name != "noid":
                    self._user_ids[name.lower()] = "1"
                return "ok", [object()] * 7

            async def fetch_user_replies_gql(self, name):
                if name == "ghost" and self.variant == "ours":
                    self.stats["gql_tab_no_user"] += 1
                    return "failed", []
                if name == "broken":
                    return "failed", []
                return "ok", [object()] * 4

        rows = asyncio.run(probe_tab.probe(["ghost", "fine", "broken", "noid"], first=5, pause=0, client=FakeClient()))
        by = {r["user"]: r for r in rows}
        self.assertEqual(by["@ghost"]["ours"], "hidden2")  # two trials per variant
        self.assertEqual(by["@ghost"]["doc"], "ok2")
        self.assertEqual(by["@fine"]["ours"], "ok2")
        self.assertEqual(by["@broken"]["full"], "fail2")
        self.assertEqual(by["@noid"]["ours"], "no-id")
        text = probe_tab.render(rows)
        self.assertIn("hidden with 'ours' (and never ok): 1", text)
        self.assertIn("'doc' returned replies for 1 of those 1", text)
        self.assertIn("totals over all queries", text)


class ProbeHelpers(unittest.TestCase):
    TCP = (
        "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
        "   0: 0100007F:C350 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 12345 1 0 100 0 0 10 0\n"
        "   1: 00000000:0016 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 99999 1 0 100 0 0 10 0\n"
        "   2: 0100007F:C351 0100007F:9999 01 00000000:00000000 00:00000000 00000000     0        0 12346 1 0 100 0 0 10 0\n"
        "   3: 0100007F:C352 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 55555 1 0 100 0 0 10 0\n"
        "   4: 0100007F:C353 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 12347 1 0 100 0 0 10 0\n"
        "   5: 0100007F:C350 0100007F:A001 01 00000000:00000000 00:00000000 00000000     0        0 70001 1 0 100 0 0 10 0\n"
        "   6: 0100007F:C350 0100007F:A002 01 00000000:00000000 00:00000000 00000000     0        0 70002 1 0 100 0 0 10 0\n"
        "   7: 0100007F:C353 0100007F:A003 01 00000000:00000000 00:00000000 00000000     0        0 70003 1 0 100 0 0 10 0\n"
        "   8: 0100007F:C350 0100007F:A004 06 00000000:00000000 00:00000000 00000000     0        0 70004 1 0 100 0 0 10 0\n"
    )

    def test_listeners_of_our_sockets_with_their_live_connections(self):
        import probe_tab

        # 0xC350 = 50000 (two established, one TIME_WAIT), 0xC353 = 50003 (one established), 0xC351 is not listening,
        # 0xC352 is not ours, port 22 listens on all interfaces.
        ours = {"12345", "12346", "99999", "12347"}
        self.assertEqual(probe_tab.parse_listeners(self.TCP, ours), {50000: 2, 50003: 1})
        self.assertEqual(probe_tab.parse_listeners(self.TCP, set()), {})
        self.assertEqual(probe_tab.parse_listeners("garbage", {"1"}), {})

    def test_the_nodes_in_use_are_chosen_by_live_connections(self):
        import probe_tab

        counts = {40000: 0, 40001: 5, 40002: 0, 40003: 2, 40004: 9, 40005: 0}
        self.assertEqual(probe_tab.choose_ports(counts, 2), ([40004, 40001], 3))
        self.assertEqual(probe_tab.choose_ports(counts, 10), ([40004, 40001, 40003], 3))  # never the dead ones
        ports, in_use = probe_tab.choose_ports({40000: 0, 40001: 0, 40002: 0}, 2)  # idle parser: random fallback
        self.assertEqual(in_use, 0)
        self.assertEqual(len(ports), 2)

    def test_load_ids_is_tolerant(self):
        import tempfile

        import probe_tab

        folder = tempfile.mkdtemp()
        good = os.path.join(folder, "ids.json")
        Path(good).write_text('{"alice": "1", "bob": 2}')
        self.assertEqual(probe_tab.load_ids(good), {"alice": "1", "bob": "2"})
        self.assertEqual(probe_tab.load_ids(os.path.join(folder, "missing.json")), {})
        bad = os.path.join(folder, "bad.json")
        Path(bad).write_text("[1, 2")
        self.assertEqual(probe_tab.load_ids(bad), {})

    def test_ids_from_file_skip_the_html_page_and_failures_are_explained(self):
        import probe_tab

        class Client:
            def __init__(self):
                self._tab_gql = True
                self._tab_first = 5
                self._user_ids = {}
                self.stats = Counter()
                self.status_kinds = Counter({"login_tab": 3})
                self.error_kinds = Counter({"Failed to perform, curl: (N) .": 2})
                self.html_calls = []

            def set_tab_variant(self, v):
                pass

            async def fetch_user_replies(self, name):
                self.html_calls.append(name)
                return "failed", []

            async def fetch_user_replies_gql(self, name):
                return "failed", []

        client = Client()
        rows = asyncio.run(probe_tab.probe(["Known", "unknown"], pause=0, client=client, ids={"known": "9"}))
        self.assertEqual(client.html_calls, ["unknown"])  # the known one never needed the 1 MB page
        self.assertEqual(rows[0]["id_from"], "id from file")
        self.assertEqual(rows[0]["ours"], "fail2")
        self.assertEqual(rows[1]["ours"], "no-id")
        text = probe_tab.render(rows, client)
        self.assertIn("why requests failed", text)
        self.assertIn("status login_tab: 3", text)


class Survey(unittest.TestCase):
    def test_survey_tells_exit_dependence_apart_from_user_dependence(self):
        import probe_tab

        plan = {  # (exit, user) -> outcome
            ("a", "u1"): "hidden", ("a", "u2"): "ok", ("a", "u3"): "hidden",
            ("b", "u1"): "ok", ("b", "u2"): "ok", ("b", "u3"): "hidden",
            ("c", "u1"): "401", ("c", "u2"): "fail", ("c", "u3"): "ok",
        }

        class Client:
            def __init__(self, exit_name):
                self.exit = exit_name
                self._user_ids = {}
                self.stats = Counter()
                self.status_kinds = Counter()
                self.closed = False

            async def fetch_user_replies_gql(self, name):
                outcome = plan[(self.exit, name)]
                if outcome == "ok":
                    return "ok", [object()]
                if outcome == "hidden":
                    self.stats["gql_tab_no_user"] += 1
                if outcome == "401":
                    self.status_kinds["401_gql"] += 1
                return "failed", []

            def close(self):
                self.closed = True

        async def fake_geo(proxy):
            return {"a": "TR", "b": "DE", "c": "DE"}[proxy]

        result = asyncio.run(
            probe_tab.survey(["a", "b", "c"], ["u1", "u2", "u3", "nobody"], {"u1": "1", "u2": "2", "u3": "3"}, factory=Client, geo=True, geo_fn=fake_geo)
        )
        self.assertEqual(result["names"], ["u1", "u2", "u3"])  # "nobody" has no userID
        self.assertEqual(result["outcome"]["a"], {"u1": "hidden", "u2": "ok", "u3": "hidden"})
        self.assertEqual(result["outcome"]["c"], {"u1": "401", "u2": "fail", "u3": "ok"})
        text = probe_tab.render_survey(result)
        self.assertIn("users hidden on at least one exit: 2 of 3; of them ok on another exit: 2", text)  # u1 ok on b, u3 ok on c
        self.assertIn("exits that answered 'hidden' at least once: 2 of 3", text)
        self.assertIn("TR: 1 exits, 1 / 2 / 0 / 0", text)
        self.assertIn("DE: 2 exits, 3 / 1 / 1 / 1", text)
        self.assertLess(text.index("#01   TR"), text.index("#02"))  # the exit with most 'hidden' comes first


class AutotuneThresholds(unittest.TestCase):
    def tune(self):
        return {"conc": 20, "prev_conc": None, "prev_rps": 0.0, "hold": 0}

    def test_defaults_keep_the_old_behaviour(self):
        tune = self.tune()
        self.assertIn("backing off", _autotune(tune, 20, 100, 20.0, block_ratio=0.0, ok_ratio=0.77))
        self.assertIn("raising", _autotune(self.tune(), 20, 100, 20.0, block_ratio=0.0, ok_ratio=0.95))
        self.assertIsNone(_autotune(self.tune(), 20, 100, 20.0, block_ratio=0.0, ok_ratio=0.85))  # between the two: hold

    def test_configured_thresholds_let_a_pool_with_a_fifth_resting_grow(self):
        tune = self.tune()
        message = _autotune(tune, 20, 100, 20.0, block_ratio=0.0, ok_ratio=0.77, ok_backoff=0.6, ok_raise=0.7)
        self.assertIn("raising", message)
        self.assertGreater(tune["conc"], 20)

    def test_block_thresholds(self):
        self.assertIn("backing off", _autotune(self.tune(), 20, 100, 20.0, block_ratio=0.06, ok_ratio=0.95, block_backoff=0.05))
        self.assertIsNone(_autotune(self.tune(), 20, 100, 20.0, block_ratio=0.04, ok_ratio=0.95, block_backoff=0.05, block_raise=0.02))


class FakeClock:
    now = 1000.0

    def __call__(self):
        return self.now


class CooldownBackoff(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.real = proxies_module.time.monotonic
        proxies_module.time.monotonic = self.clock

    def tearDown(self):
        proxies_module.time.monotonic = self.real

    def rest(self, pool, proxy):
        return pool._banned_until[proxy] - self.clock.now

    def test_default_is_a_fixed_cooldown(self):
        pool = ProxyPool(["http://a:1", "http://b:1", "http://c:1"], cooldown_seconds=100.0)
        for _ in range(3):
            pool.ban("http://a:1")
            self.assertAlmostEqual(self.rest(pool, "http://a:1"), 100.0)

    def test_repeat_offender_rests_longer_until_it_succeeds(self):
        pool = ProxyPool(["http://a:1", "http://b:1", "http://c:1"], cooldown_seconds=100.0)
        pool.set_cooldown_backoff(4)
        rests = []
        for _ in range(5):
            pool.ban("http://a:1")
            rests.append(self.rest(pool, "http://a:1"))
        self.assertEqual(rests, [100.0, 200.0, 400.0, 400.0, 400.0])  # capped at 4x
        pool.ok("http://a:1", 1.0)
        pool.ban("http://a:1")
        self.assertAlmostEqual(self.rest(pool, "http://a:1"), 100.0)  # a success starts over
        pool.ban("http://b:1", 50.0)
        self.assertAlmostEqual(self.rest(pool, "http://b:1"), 50.0)  # per proxy

    def test_mixed_pool_passes_it_on_and_keeps_the_streak(self):
        static = ProxyPool([f"http://p{i}:1" for i in range(6)], cooldown_seconds=100.0)
        mixed = MixedPool(None, static, 1.0)
        mixed.set_cooldown_backoff(8)
        mixed.ban("http://p0:1", 60.0)  # static floor is 180 s
        mixed.ban("http://p0:1", 60.0)
        self.assertAlmostEqual(mixed._static._banned_until["http://p0:1"] - self.clock.now, 360.0)
        mixed.update_static([f"http://p{i}:1" for i in range(6)])
        self.assertEqual(mixed._static._streak.get("http://p0:1"), 2)
        mixed.ban("http://p0:1", 60.0)
        self.assertAlmostEqual(mixed._static._banned_until["http://p0:1"] - self.clock.now, 720.0)


if __name__ == "__main__":
    unittest.main()
