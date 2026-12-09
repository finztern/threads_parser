"""Tests for the page-structure probe (what an early abort of the download would save). Run: python3 -m unittest discover -s tests -v"""
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, ROOT)

import probe_pages  # noqa: E402


class Post:
    def __init__(self, external_id):
        self.external_id = external_id


def extractor(html, arg):
    """Stand-in for the real extractor: ids found inside data-sjs blocks that contain the marker."""
    ids = []
    for start, end in probe_pages.marker_blocks(html, "MARK"):
        ids += re.findall(r'"id":"(\w+)"', html[start:end])
    return [Post(i) for i in ids]


def block(body, sjs=True):
    return f'<script type="application/json"{" data-sjs" if sjs else ""}>{body}</script>'


def page(blocks_at):
    """A page: filler script blocks (KB sizes) with marker blocks at the given positions (index -> id)."""
    parts = ["<html><head>"]
    for i in range(40):
        parts.append(block("x" * 10_000, sjs=bool(i % 2)))  # 40 filler blocks of 10 KB, half of them data-sjs without the marker
        if i in blocks_at:
            parts.append(block('{"MARK":1,"id":"%s"}' % blocks_at[i]))
    parts.append("</head></html>")
    return "".join(parts)


class Structure(unittest.TestCase):
    def test_marker_blocks_are_the_data_sjs_blocks_with_the_marker_only(self):
        html = block('{"MARK":1}') + block("MARK but not data-sjs", sjs=False) + block("no marker") + block('{"MARK":2}')
        spans = probe_pages.marker_blocks(html, "MARK")
        self.assertEqual(len(spans), 2)
        self.assertTrue(all(html[s:e].endswith("</script>") for s, e in spans))
        self.assertEqual(probe_pages.marker_blocks("nothing here", "MARK"), [])

    def test_cut_for_gap(self):
        spans = [(100, 200), (250, 300), (5000, 5100)]
        self.assertEqual(probe_pages.cut_for_gap(spans, 1000, 10_000), 1300)  # the cluster ends at 300, the next block is far away
        self.assertEqual(probe_pages.cut_for_gap(spans, 10_000, 10_000), 10_000)  # a wide gap reads on to the last block, then to the end
        self.assertEqual(probe_pages.cut_for_gap([], 1000, 777), 777)

    def test_blocks_early_in_the_page_save_most_of_it_and_lose_nothing(self):
        html = page({0: "a", 1: "b", 2: "c"})
        found = probe_pages.analyze(html, "MARK", extractor, "")
        self.assertEqual(found["posts"], 3)
        self.assertLess(found["needed"], 0.1)
        for g in (10, 30):
            self.assertTrue(found["gaps"][g]["same"])
            self.assertLess(found["gaps"][g]["read"], 0.25)

    def test_a_late_block_is_lost_by_a_short_gap_and_kept_by_a_long_one(self):
        html = page({0: "a", 1: "b", 35: "late"})  # the last data block is ~350 KB after the first cluster
        found = probe_pages.analyze(html, "MARK", extractor, "")
        self.assertEqual(found["posts"], 3)
        self.assertGreater(found["needed"], 0.8)
        self.assertFalse(found["gaps"][10]["same"])
        self.assertEqual(found["gaps"][10]["lost"], 1)
        self.assertTrue(found["gaps"][120]["same"] is False or found["gaps"][120]["lost"] == 0)  # 120 KB still stops before 350 KB
        wide = probe_pages.analyze(html, "MARK", extractor, "", gaps_kb=(400,))
        self.assertTrue(wide["gaps"][400]["same"])

    def test_a_page_without_the_marker_is_not_usable(self):
        self.assertIsNone(probe_pages.analyze(block("nothing"), "MARK", extractor, ""))

    def test_summary_text(self):
        results = [probe_pages.analyze(page({0: "a"}), "MARK", extractor, ""), probe_pages.analyze(page({0: "b", 1: "c"}), "MARK", extractor, "")]
        text = probe_pages.summarize("post page", results, failed=1)
        self.assertIn("2 pages (1 failed", text)
        self.assertIn("saves", text)
        self.assertIn("same posts on 2 of 2 pages", text)
        self.assertIn("no usable page", probe_pages.summarize("x", [], 3))

    def test_samples_are_read_from_the_parsers_files(self):
        folder = tempfile.mkdtemp()
        hot = Path(folder, "hot.json")
        hot.write_text(json.dumps({"posts": {"111": ["alice", "CODE1", 1, 2, 3, 0.5, 0, 9], "222": ["bob", "CODE2", 1, 2, 3, 0.5, 0, 9]}}))
        tabs = Path(folder, "targets.json")
        tabs.write_text(json.dumps({"targets": {"carol": [1, 2, 3, 4, 5], "dave": [1, 2, 3, 4, 5]}}))
        rows = dict((arg, url) for url, arg in probe_pages.sample_hot(str(hot), 5))
        self.assertEqual(rows["111"], "https://www.threads.com/@alice/post/CODE1")
        self.assertEqual({a for _, a in probe_pages.sample_tabs(str(tabs), 5)}, {"carol", "dave"})
        self.assertEqual(probe_pages.sample_hot(os.path.join(folder, "missing.json"), 3), [])


if __name__ == "__main__":
    unittest.main()


class SentIdsAudit(unittest.TestCase):
    def test_record_sent_writes_epoch_and_id_and_is_off_without_a_path(self):
        from scraper.worker import record_sent

        folder = tempfile.mkdtemp()
        path = os.path.join(folder, "sent_ids.txt")
        record_sent(["a1", "b2"], path)
        record_sent([], path)  # nothing to write
        record_sent(["c3"], path)
        lines = Path(path).read_text().splitlines()
        self.assertEqual([line.split("\t")[1] for line in lines], ["a1", "b2", "c3"])
        self.assertTrue(all(line.split("\t")[0].isdigit() for line in lines))
        record_sent(["x"], "")  # off: no path, no file, no error
        record_sent(["x"], os.path.join(folder, "missing_dir", "f.txt"))  # an unwritable path never stops the parser
