"""Tests for: userIDs kept on disk, no retries for a user the GraphQL tab cannot see, saves without loop stalls.
Run: python3 -m unittest discover -s tests -v"""
import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scraper.discovery import TargetRegistry, TargetState  # noqa: E402
from scraper.hotposts import HotPosts  # noqa: E402
from scraper.http_client import ThreadsHttpClient  # noqa: E402
from scraper.mixed_pool import MixedPool  # noqa: E402
from scraper.pipeline import RawThreadsPost  # noqa: E402
from scraper.proxies import ProxyPool  # noqa: E402

HIDDEN = (
    b'{"errors":[{"message":"execution error","code":1675030,"summary":"Not Found",'
    b'"description":"cannot see user","severity":"CRITICAL"}]}'
)
RATE_LIMIT = b'{"errors":[{"message":"Please wait a few minutes before you try again.","code":1675030}]}'
EMPTY_TAB = b'{"data":{"mediaData":{"edges":[]}}}'


def make_client(exits=8):
    pool = MixedPool(None, ProxyPool([f"http://10.0.0.{i}:80" for i in range(exits)]), 1.0)
    return ThreadsHttpClient(pool, timeout=20.0, attempts=3, parse_workers=None, static_timeout=12.0)


class FakeGql:
    """Stands in for the network: returns the queued body for every request and counts them."""

    def __init__(self, client, body):
        self.calls = 0
        self.body = body

        async def request(proxy, make, timeout):
            self.calls += 1
            return self.body

        client._gql_request = request


class UserIds(unittest.TestCase):
    def test_round_trip_and_dirty_flag(self):
        path = Path(tempfile.mkdtemp()) / "user_ids.json"
        first = make_client()
        post = RawThreadsPost(external_id="1", content="x", created_at=datetime.now(timezone.utc), url="u", author="A", username="Alice")
        post.author_pk = "42"
        first.learn_user_ids([post])
        self.assertTrue(first._user_ids_dirty)
        first.save_user_ids_sync(path)
        self.assertFalse(first._user_ids_dirty)
        self.assertEqual(json.loads(path.read_bytes()), {"alice": "42"})
        first.save_user_ids_sync(path)  # nothing changed: no rewrite
        second = make_client()
        self.assertEqual(second.load_user_ids(path), 1)
        self.assertEqual(second._user_ids["alice"], "42")
        self.assertFalse(second._user_ids_dirty)
        first.close(); second.close()

    def test_missing_and_corrupt_files_are_harmless(self):
        folder = Path(tempfile.mkdtemp())
        client = make_client()
        self.assertEqual(client.load_user_ids(folder / "nope.json"), 0)
        (folder / "bad.json").write_bytes(b"{not json")
        self.assertEqual(client.load_user_ids(folder / "bad.json"), 0)
        client.close()

    def test_async_save_respects_min_interval(self):
        path = Path(tempfile.mkdtemp()) / "ids.json"
        client = make_client()
        client._user_ids["bob"] = "7"
        client._user_ids_dirty = True

        async def go():
            await client.save_user_ids(path, min_interval=300.0)
            self.assertTrue(path.exists())
            client._user_ids["eve"] = "8"
            client._user_ids_dirty = True
            await client.save_user_ids(path, min_interval=300.0)  # too soon
            self.assertEqual(json.loads(path.read_bytes()), {"bob": "7"})

        asyncio.run(go())
        client.close()


class PerProxyGql:
    """Network stand-in that answers per exit: HIDDEN / ok / RATE_LIMIT chosen by `plan` {proxy: body}; counts calls per exit."""

    def __init__(self, client, plan, default=None):
        self.calls = []
        self.plan = plan
        self.default = default

        async def request(proxy, make, timeout):
            self.calls.append(proxy)
            return self.plan.get(proxy, self.default)

        client._gql_request = request


def rr_client(exits=8):
    client = make_client(exits)
    client._pool.set_scoring(False)  # plain round-robin: the order of exits is deterministic
    return client


class HiddenUser(unittest.TestCase):
    def test_two_exits_that_agree_make_the_user_hidden_and_he_is_skipped_afterwards(self):
        client = rr_client()
        client._user_ids["ghost"] = "99"
        fake = FakeGql(client, HIDDEN)  # every exit says "cannot see user"

        async def go():
            first = await client.fetch_user_replies_gql("ghost")
            second = await client.fetch_user_replies_gql("ghost")
            return first, second

        first, second = asyncio.run(go())
        self.assertEqual(first, ("failed", []))  # the caller falls back to the page
        self.assertEqual(second, ("failed", []))
        self.assertEqual(fake.calls, 2)  # a second opinion, then enough; the second call is skipped (0 requests)
        self.assertEqual(client.stats["gql_tab_hidden_answers"], 2)
        self.assertEqual(client.stats["gql_tab_no_user"], 1)
        self.assertEqual(client.stats["gql_tab_skipped"], 1)
        self.assertEqual(client.stats["gql_bad_answer"], 0)
        self.assertEqual(client._hidden_examples, ["ghost"])
        client.close()

    def test_skip_expires(self):
        client = rr_client()
        client._user_ids["ghost"] = "99"
        fake = FakeGql(client, HIDDEN)

        async def go():
            await client.fetch_user_replies_gql("ghost")
            client._gql_tab_skip["ghost"] = time.monotonic() - 1  # the TTL ran out
            await client.fetch_user_replies_gql("ghost")

        asyncio.run(go())
        self.assertEqual(fake.calls, 4)  # 2 + 2
        client.close()

    def test_other_errors_are_still_retried_on_other_exits(self):
        client = rr_client()
        client._user_ids["bob"] = "5"
        fake = FakeGql(client, RATE_LIMIT)  # about the exit, not the user
        label, posts = asyncio.run(client.fetch_user_replies_gql("bob"))
        self.assertEqual((label, posts), ("failed", []))
        self.assertEqual(fake.calls, 3)  # all http_attempts used, as before
        self.assertEqual(client.stats["gql_bad_answer"], 3)
        self.assertEqual(client.stats["gql_tab_no_user"], 0)
        client.close()

    def test_normal_answer_is_unaffected(self):
        client = rr_client()
        client._user_ids["bob"] = "5"
        fake = FakeGql(client, EMPTY_TAB)
        label, posts = asyncio.run(client.fetch_user_replies_gql("bob"))
        self.assertEqual((label, posts, fake.calls), ("ok", [], 1))
        self.assertEqual(client.stats["gql_tab_ok"], 1)
        client.close()


class HiddenExit(unittest.TestCase):
    """The survey found exits that say "cannot see user" for every user: they are rested, the users are not."""

    def setup(self):
        client = rr_client(2)  # two exits: the bad one is asked in every call, so strikes add up
        bad = client._pool._static._proxies[0]  # the pool shuffles its list once; round-robin asks this exit first
        fake = PerProxyGql(client, {bad: HIDDEN}, default=EMPTY_TAB)
        for name in ("a", "b", "c", "d"):
            client._user_ids[name] = "1"
        return client, bad, fake

    def test_the_user_is_not_blamed_when_another_exit_sees_him(self):
        client, bad, fake = self.setup()

        async def go():
            return [await client.fetch_user_replies_gql(n) for n in ("a", "b", "c", "d")]

        results = asyncio.run(go())
        self.assertTrue(all(label == "ok" for label, _ in results))
        self.assertEqual(client._gql_tab_skip, {})  # nobody was skipped
        self.assertEqual(client.stats["gql_tab_no_user"], 0)
        client.close()

    def test_an_exit_with_enough_strikes_rests_and_is_not_asked_again(self):
        client, bad, fake = self.setup()

        async def go():
            for n in ("a", "b", "c", "d"):
                await client.fetch_user_replies_gql(n)

        asyncio.run(go())
        self.assertEqual(client.stats["gql_tab_exit_rested"], 1)
        self.assertGreater(client._gql_block[bad] - time.monotonic(), 1700)  # 30 minutes
        asked_after_rest = fake.calls[fake.calls.index(bad) :]
        self.assertEqual(asked_after_rest.count(bad), 2)  # two strikes, then never again in these four calls
        client.close()

    def test_an_exit_that_sees_users_forgives_its_strikes(self):
        client, bad, fake = self.setup()
        client._gql_hidden_strikes[bad] = 1
        fake.plan = {}  # the exit recovered: it answers normally now

        async def go():
            await client.fetch_user_replies_gql("a")
            await client.fetch_user_replies_gql("b")

        asyncio.run(go())
        self.assertNotIn(bad, client._gql_hidden_strikes)
        self.assertNotIn(bad, client._gql_block)
        client.close()


class ExitRest(unittest.TestCase):
    """GraphQL stays off an exit that keeps failing, for longer each time, and no request is sent when all exits are resting."""

    def test_rest_doubles_up_to_the_cap_and_a_success_starts_over(self):
        client = rr_client(2)
        exit_a = "http://10.0.0.0:80"
        rests = []
        for _ in range(8):
            before = time.monotonic()
            client._gql_rest(exit_a, 180.0)
            rests.append(round(client._gql_block[exit_a] - before))
        self.assertEqual(rests[:4], [180, 360, 720, 1440])
        self.assertEqual(rests[-1], 6 * 3600)  # capped
        client._gql_streak.pop(exit_a)  # what a success does
        client._gql_rest(exit_a, 180.0)
        self.assertAlmostEqual(client._gql_block[exit_a] - time.monotonic(), 180, delta=2)
        client.close()

    def test_a_401_rests_the_exit_longer_each_time_and_a_good_exit_takes_over(self):
        from scraper.http_client import _GqlRejected

        client = rr_client(2)
        bad = client._pool._static._proxies[0]
        calls = []

        async def request(proxy, make, timeout):
            calls.append(proxy)
            if proxy == bad:
                raise _GqlRejected(401, "gql")
            return EMPTY_TAB

        client._gql_request = request
        client._user_ids["bob"] = "5"

        async def go():
            outcomes = []
            for _ in range(3):
                outcomes.append(await client.fetch_user_replies_gql("bob"))
                client._gql_block[bad] = 0.0  # the rest is over (time passed)
            return outcomes

        outcomes = asyncio.run(go())
        self.assertTrue(all(label == "ok" for label, _ in outcomes))  # the good exit answered every time
        self.assertEqual(client._gql_streak[bad], 3)  # three 401s in a row
        self.assertEqual(calls.count(bad), 3)
        client._gql_rest(bad, 180.0)
        self.assertGreater(client._gql_block[bad] - time.monotonic(), 180 * 2**3 - 5)  # 4th failure in a row: 8 x the base
        client.close()

    def test_when_every_exit_rests_no_request_is_sent(self):
        client = rr_client(5)
        client._user_ids["bob"] = "5"
        fake = FakeGql(client, EMPTY_TAB)
        for proxy in client._pool._static._proxies:
            client._gql_block[proxy] = time.monotonic() + 1000
        before = client.stats["requests"]
        label, posts = asyncio.run(client.fetch_user_replies_gql("bob"))
        self.assertEqual((label, posts), ("failed", []))
        self.assertEqual(fake.calls, 0)
        self.assertEqual(client.stats["requests"], before)
        self.assertEqual(client.stats["gql_no_exit"], 1)
        client.close()

    def test_the_one_free_exit_among_many_is_found(self):
        client = rr_client(12)
        client._user_ids["bob"] = "5"
        free = client._pool._static._proxies[7]
        for proxy in client._pool._static._proxies:
            if proxy != free:
                client._gql_block[proxy] = time.monotonic() + 1000
        fake = PerProxyGql(client, {}, default=EMPTY_TAB)

        async def go():
            return [await client.fetch_user_replies_gql("bob") for _ in range(5)]

        results = asyncio.run(go())
        self.assertTrue(all(label == "ok" for label, _ in results))
        self.assertEqual(set(fake.calls), {free})
        client.close()


class AsyncSaves(unittest.TestCase):
    def test_registry_async_save_writes_the_same_data(self):
        folder = Path(tempfile.mkdtemp())
        registry = TargetRegistry(folder / "a.json")
        registry.observe({f"user{i}" for i in range(500)})
        registry._dirty = True
        registry.save(force=True)
        sync_data = json.loads((folder / "a.json").read_bytes())
        registry._file = folder / "b.json"
        registry._dirty = True
        asyncio.run(registry.save_async(force=True))
        self.assertEqual(json.loads((folder / "b.json").read_bytes()), sync_data)
        self.assertFalse(registry._dirty)

    def test_hot_async_save_writes_the_same_data(self):
        folder = Path(tempfile.mkdtemp())
        hot = HotPosts(folder / "a.json", max_posts=10_000)
        now = time.time()
        posts = []
        for i in range(300):
            post = RawThreadsPost(external_id=str(10**17 + i), content="x", created_at=datetime.fromtimestamp(now - 60, tz=timezone.utc), url="u", author="A", username=f"user{i % 20}")
            post.extra = {"direct_reply_count": 9}
            post.code = "C" + str(i)
            posts.append(post)
        hot.observe(posts, now=now)
        hot._dirty = True
        hot.save(force=True)
        sync_data = json.loads((folder / "a.json").read_bytes())
        self.assertGreater(len(sync_data["posts"]), 0)
        hot._file = folder / "b.json"
        hot._dirty = True
        asyncio.run(hot.save_async(force=True))
        self.assertEqual(json.loads((folder / "b.json").read_bytes()), sync_data)

    def test_changes_made_during_a_save_are_not_lost(self):
        folder = Path(tempfile.mkdtemp())
        registry = TargetRegistry(folder / "a.json")
        registry.observe({f"user{i}" for i in range(20_000)})
        registry._dirty = True

        async def go():
            saving = asyncio.create_task(registry.save_async(force=True))
            await asyncio.sleep(0)  # the save is now between two slices
            registry._dirty = True  # something changed meanwhile
            await saving

        asyncio.run(go())
        self.assertTrue(registry._dirty)  # so the next cycle saves again

    def test_async_save_stalls_the_loop_less(self):
        folder = Path(tempfile.mkdtemp())
        registry = TargetRegistry(folder / "a.json")
        for i in range(120_000):
            registry._targets[f"user_{i}_name"] = TargetState(interval=300.0 + i % 997, next_due=1.7e9 + i, scrapes=i % 40, fresh_total=i % 90, yield_ema=(i % 300) / 100)

        async def worst_stall(sync):
            stalls = []
            stop = asyncio.Event()

            async def monitor():
                while not stop.is_set():
                    start = time.perf_counter()
                    await asyncio.sleep(0.005)
                    stalls.append(time.perf_counter() - start - 0.005)

            task = asyncio.create_task(monitor())
            await asyncio.sleep(0.1)
            registry._dirty = True
            if sync:
                registry.save(force=True)
            else:
                await registry.save_async(force=True)
            await asyncio.sleep(0.1)
            stop.set()
            await task
            return max(stalls)

        sync_stall = asyncio.run(worst_stall(True))
        async_stall = asyncio.run(worst_stall(False))
        print(f"\n  loop stall saving 120k targets: inline {sync_stall * 1000:.0f} ms -> async {async_stall * 1000:.0f} ms")
        self.assertLess(async_stall, sync_stall * 0.7)


if __name__ == "__main__":
    unittest.main()
