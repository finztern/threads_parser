"""The home overlay must define the extra shard processes the way scripts/scale_test.sh expects. Run: python3 -m unittest discover -s tests -v"""
import os
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class Loader(yaml.SafeLoader):
    pass


Loader.add_constructor("!reset", lambda loader, node: [])


def load(name):
    with open(os.path.join(ROOT, name)) as handle:
        return yaml.load(handle, Loader=Loader)["services"]


class HomeOverlay(unittest.TestCase):
    def setUp(self):
        self.home = load("docker-compose.home.yml")
        self.base = load("docker-compose.yml")

    def test_every_process_runs_in_home_mode(self):
        for name in ("parser", "parser2", "parser3"):
            service = self.home[name]
            self.assertEqual(service["network_mode"], "host", name)
            self.assertEqual(service["environment"]["VPN_ONLY"], "1", name)
            self.assertEqual(service["environment"]["CONFIG_OVERLAY"], "/app/config.home.yaml", name)
            self.assertIn("./config.home.yaml:/app/config.home.yaml:ro", service["volumes"], name)

    def test_each_process_has_its_own_state_and_shard(self):
        mounts = {"parser": ("./data", "./debug"), "parser2": ("./data2", "./debug2"), "parser3": ("./data3", "./debug3")}
        shards = {"parser": "${PARSER_SHARD:-}", "parser2": "${PARSER2_SHARD:-}", "parser3": "${PARSER3_SHARD:-}"}
        for name, (data, debug) in mounts.items():
            volumes = self.home[name]["volumes"]
            self.assertIn(f"{data}:/app/data", volumes, name)
            self.assertIn(f"{debug}:/app/debug", volumes, name)
        self.assertEqual(self.base["parser"]["environment"]["PARSER_SHARD"], shards["parser"])
        self.assertEqual(self.base["parser2"]["environment"]["PARSER_SHARD"], shards["parser2"])
        self.assertEqual(self.home["parser3"]["environment"]["PARSER_SHARD"], shards["parser3"])

    def test_extra_processes_are_opt_in_and_get_cpu_limits(self):
        self.assertEqual(self.base["parser2"]["profiles"], ["p2"])
        self.assertEqual(self.home["parser3"]["profiles"], ["p3"])
        self.assertIn("PARSER2_CPUS", self.home["parser2"]["cpus"])
        self.assertIn("PARSER3_CPUS", self.home["parser3"]["cpus"])
        self.assertIn("build", self.home["parser3"])  # parser3 exists only in the overlay, so it must be complete
        self.assertIn("ulimits", self.home["parser3"])


if __name__ == "__main__":
    unittest.main()
