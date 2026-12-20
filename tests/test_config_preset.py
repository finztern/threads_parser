"""config.home.yaml is the preset a fresh clone starts with: it must keep the values the measurements settled on. Run: python3 -m unittest discover -s tests -v"""
import os
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class HomePreset(unittest.TestCase):
    def setUp(self):
        with open(os.path.join(ROOT, "config.home.yaml")) as handle:
            self.cfg = yaml.safe_load(handle)

    def test_own_subscription_only(self):
        self.assertEqual(self.cfg["proxy_sources"], [])
        self.assertEqual(self.cfg["vpn_sources"], [])  # the sing-box path needs it empty

    def test_the_values_the_measurements_settled_on(self):
        self.assertEqual(self.cfg["max_requests_per_second"], 0)  # a cap of 20-35 held the second copy back
        self.assertGreaterEqual(self.cfg["http_concurrency_max"], 200)
        self.assertGreaterEqual(self.cfg["vpn_keep"], 100)
        self.assertLessEqual(self.cfg["autotune_ok_backoff"], 0.6)  # with ~100 own exits a fifth resting is normal
        self.assertTrue(self.cfg["graphql_tabs"])
        self.assertFalse(self.cfg["graphql_hot"])  # exits cannot carry the hot pages
        self.assertGreaterEqual(self.cfg["target_rate_per_second"], 150)  # the send cap is per process

    def test_env_example_documents_the_mode(self):
        text = open(os.path.join(ROOT, ".env.example")).read()
        for key in ("VPN_SOURCES_EXTRA", "STORE_ENDPOINT", "PARSER_SHARD", "PARSER_CPUS"):
            self.assertIn(key, text)


if __name__ == "__main__":
    unittest.main()
