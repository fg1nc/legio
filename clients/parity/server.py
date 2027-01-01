"""Run both installed clients against a private, disposable legio-server process."""

import json
import os
import queue
import re
import secrets
import subprocess
import tempfile
import time
import unittest
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from legio_client import (
    INTEGER,
    LIST,
    LONG,
    MAP_ENTRY_LISTENER,
    MAP_EVICT,
    MAP_EXECUTE_ON_ENTRIES,
    MAP_FLUSH,
    MAP_FOLLOW,
    MAP_LOAD_KEYS,
    MAP_MAX_IDLE,
    MAP_PUT_IF_ABSENT_TTL,
    MAP_PUT_TRANSIENT,
    MAP_REMOVE_ALL_PREDICATE,
    MAP_SET_TTL,
    MULTIMAP,
    QUEUE_ITEM_LISTENER,
    REPLICATED_ENTRY_LISTENER,
    RINGBUFFER,
    SET_ITEM_LISTENER,
    TEXT,
    TOPIC_PUBLISH_ALL,
    Legio,
    LegioError,
    Nuntius,
    Processor,
    Query,
    RingBuffer,
    SequenceGone,
    SessionLost,
    Task,
    Update,
)


class ServerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.folder = Path(folder.name)
        cls.operator = secrets.token_hex(24)
        cls.writer = secrets.token_hex(24)
        env = {k: v for k, v in os.environ.items() if not k.startswith("LEGIO_")}
        env.update(
            LEGIO_MULTICAST="false",
            LEGIO_PERSIST_IDENTITY="false",
            LEGIO_HTTP_PORT="0",
            LEGIO_LOG_COLOR="never",
            LEGIO_HTTP_TOKEN=cls.operator,
            LEGIO_HTTP_CLIENTS=f"demo:{cls.writer}:rw=cities,rw=ids",
        )
        log = cls.folder / "server.log"
        libs = Path("legio-server/build/install/legio-server/lib").resolve()
        with log.open("wb") as stream:
            server = subprocess.Popen(
                ["java", "-cp", str(libs / "*"), "io.fginc.legio.server.LegioServer"],
                cwd=cls.folder,
                env=env,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )
        cls.addClassCleanup(cls.stop, server)
        deadline = time.monotonic() + 30
        while server.poll() is None and time.monotonic() < deadline:
            match = re.search(rb"API on port (\d+),", log.read_bytes())
            if match:
                cls.url = f"http://127.0.0.1:{int(match[1])}"
                return
            time.sleep(0.1)
        raise RuntimeError(log.read_text(errors="replace"))

    @staticmethod
    def stop(server):
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()

    def test_map_listing_obeys_read_grants_and_omits_values(self):
        with Nuntius(self.url, token=self.operator) as admin:
            admin.map("private").put("outside", "secret")
        with Nuntius(self.url, token=self.writer) as client:
            cities = client.map("cities")
            cities.put("été +/", "Paris\n")
            try:
                view = client.observe()
                self.assertIn("cities", view.map_names())
                self.assertNotIn("private", view.map_names())
                catalog = {m.name: m.health for m in view.maps().maps}
                self.assertNotIn("private", catalog)
                self.assertGreaterEqual(catalog["cities"].entries, 1)
                page = view.page("cities", filter="ÉTÉ +/")
                self.assertEqual(
                    [("été +/", "Paris\n")], [(row.key, row.value) for row in page.rows]
                )
                keys = view.page("cities", columns="KEYS", filter="ÉTÉ +/")
                self.assertIsNone(keys.rows[0].value)
                with self.assertRaises(LegioError) as error:
                    view.page("private")
                self.assertEqual(403, error.exception.status)
            finally:
                cities.remove("été +/")

    def test_map_interoperability_and_permissions(self):
        v1 = Legio(self.url, token=self.writer)
        key = "été + /?%2F"
        with Nuntius(self.url, token=self.writer) as client:
            cities = client.map("cities", "AVAILABLE")
            self.assertTrue(cities.put_if_absent(key, "Paris"))
            self.assertFalse(cities.put_if_absent(key, "Lyon"))
            self.assertIn(MAP_PUT_IF_ABSENT_TTL, client.capabilities())
            self.assertFalse(cities.put_if_absent(key, "Lyon", 60_000))
            self.assertTrue(cities.put_if_absent("brief", "Lyon", 60_000))
            self.assertEqual("Lyon", cities.remove("brief"))
            self.assertLessEqual({MAP_SET_TTL, MAP_MAX_IDLE}, client.capabilities())
            self.assertFalse(cities.set_ttl("brief", 60_000))
            self.assertIsNone(cities.put("brief", "", 60_000, 30_000))
            self.assertEqual("", cities.put("brief", "Lyon", 0, 30_000))
            self.assertFalse(cities.put_if_absent("brief", "Nice", 0, 30_000))
            self.assertTrue(cities.set_ttl("brief", 60_000))
            self.assertEqual("Lyon", cities.get("brief"))
            self.assertTrue(cities.set_ttl("brief", 1))
            time.sleep(0.05)
            self.assertIsNone(cities.get("brief"))
            self.assertLessEqual(
                {MAP_EVICT, MAP_PUT_TRANSIENT, MAP_FLUSH, MAP_LOAD_KEYS}, client.capabilities()
            )
            self.assertFalse(cities.evict("brief"))
            self.assertIsNone(cities.put_transient("brief", "Nice", 60_000))
            self.assertIsNone(cities.put_transient("brief", "\n"))
            self.assertEqual("\n", cities.get("brief"))
            self.assertTrue(cities.evict("brief"))
            self.assertIsNone(cities.get("brief"))
            # No database behind this map: nothing to load.
            with self.assertRaises(LegioError) as error:
                cities.load_all(["brief"], True)
            self.assertEqual(503, error.exception.status)
            for whole in (cities.evict_all, cities.flush):
                with self.assertRaises(LegioError) as error:
                    whole()
                self.assertEqual(403, error.exception.status)
            self.assertEqual("Paris", v1.get("cities", key, consistency="AVAILABLE"))
            self.assertTrue(cities.contains_key(key))
            self.assertEqual("Paris", v1.put("cities", key, ""))
            self.assertEqual("", cities.put(key, "\ufeff東京\r\n", 0))
            self.assertEqual("\ufeff東京\r\n", cities.get(key))
            self.assertTrue(cities.replace(key, ""))
            self.assertEqual("", cities.remove(key))
            self.assertIsNone(v1.get("cities", key))
            with self.assertRaises(LegioError) as error:
                client.reports().info()
            self.assertEqual(403, error.exception.status)

    def test_operations_on_matching_entries(self):
        with Nuntius([self.url], token=self.operator) as admin:
            cities = admin.map("matching")
            cities.put_all({"a": "open", "b": "paid", "c": "paid"})
            self.assertLessEqual({MAP_REMOVE_ALL_PREDICATE, MAP_EXECUTE_ON_ENTRIES}, admin.capabilities())
            self.assertEqual(2, cities.execute_on_entries(Processor("APPEND", "+é"), "this = 'paid'"))
            self.assertEqual("paid+é", cities.get("b"))
            self.assertEqual(1, cities.remove_all(where="this = 'paid+é' and __key > 'b'"))
            self.assertEqual({"a": "open", "b": "paid+é"}, cities.get_all(["a", "b", "c"]))
            with self.assertRaises(LegioError) as error:
                cities.remove_all(where="not a condition")
            self.assertEqual(400, error.exception.status)
            self.assertEqual(2, cities.remove_all(where="*"))
        with Nuntius(self.url, token=self.writer) as client:
            cities = client.map("cities")
            for refused in (
                lambda: cities.remove_all(where="*"),
                lambda: cities.execute_on_entries(Processor("REMOVE"), "*"),
            ):
                with self.assertRaises(LegioError) as error:
                    refused()
                self.assertEqual(403, error.exception.status)

    @unittest.skipUnless(os.getenv("NUNTIUS_CONSUMER"), "run clients/parity/consumer/verify.sh")
    def test_published_java_client(self):
        consumer = Path(os.environ["NUNTIUS_CONSUMER"])
        java17 = Path(os.environ["JAVA_HOME_17_X64"]) / "bin/java"
        java21 = Path(os.environ["JAVA_HOME_21_X64"]) / "bin/java"
        client = Legio(self.url, token=self.writer)
        for classes, libs in (
            ("build/classes/java/main", "build/libs"),
            ("target/classes", "target/dependency"),
        ):
            jars = sorted((consumer / libs).glob("*.jar"))
            self.assertEqual(["api", "nuntius", "operations"], [jar.name.split("-")[1] for jar in jars])
            for jar in jars:
                with zipfile.ZipFile(jar) as archive:
                    for name in archive.namelist():
                        if name.endswith(".class"):
                            major = 65 if name.startswith("META-INF/versions/21/") else 61
                            self.assertEqual(major, int.from_bytes(archive.read(name)[6:8], "big"), name)
            path = os.pathsep.join(map(str, [consumer / classes, *jars]))
            for java in (java17, java21, "java"):
                for launch in (
                    ["-cp", path, "smoke.Consumer"],
                    ["-p", path, "-m", "example.consumer/smoke.Consumer"],
                ):
                    with Nuntius([self.url], token=self.writer) as python:
                        python.map("ids", keys=INTEGER, values=LONG).put(-7, -(2**63))
                    client.put("cities", "cross", "Python")
                    subprocess.run(
                        [java, *launch, self.url],
                        check=True,
                        timeout=30,
                        env=dict(os.environ, CLIENT_TOKEN=self.writer),
                    )
                    self.assertEqual("Java", client.remove("cities", "cross"))
                    with Nuntius([self.url], token=self.writer) as python:
                        ids = python.map("ids", keys=INTEGER, values=LONG)
                        self.assertEqual(2**63 - 1, ids.remove(-7))

    def test_typed_batches_and_replicas(self):
        with Nuntius(self.url, token=self.writer) as client:
            ids = client.map("ids", "AVAILABLE", keys=INTEGER, values=TEXT)
            data = {-4: "", 3: "Lyon\r\n", 17: "東京:+"}
            ids.put_all(data)
            self.assertEqual(data, ids.get_all([*data, 666]))
            first = ids.page(None, 2)
            self.assertIsNotNone(first.next)
            last = ids.page(first.next, 2)
            self.assertIsNone(last.next)
            self.assertEqual(data, dict(first.items + last.items))
            self.assertFalse(ids.replace(-4, "missing", "new"))
            self.assertTrue(ids.replace(-4, "", "new"))
            self.assertFalse(ids.remove(-4, "missing"))
            self.assertTrue(ids.remove(-4, "new"))
            del data[-4]
            self.assertEqual(data, ids.remove_all(data))
            copy = client.replicated_map("ids", keys=INTEGER, values=LONG)
            self.assertIsNone(copy.put(42, -7))
            self.assertEqual("-7", client.replicated_map("ids").get("42"))
            self.assertEqual(-7, copy.remove(42))

    def test_map_listeners(self):
        with Nuntius([self.url], token=self.writer) as client:
            self.assertIn(MAP_ENTRY_LISTENER, client.capabilities())
            stock = client.map("ids", keys=INTEGER, values=LONG)
            one, few, lost = queue.Queue(), queue.Queue(), []

            def next_change(events):
                event = events.get(timeout=10)
                return event.kind, event.key, event.old_value, event.value

            with (
                stock.add_entry_listener(one.put, 7, on_lost=lambda *loss: lost.append(loss)),
                stock.add_entry_listener(few.put, where="this = '1' or this = '2'"),
            ):
                stock.put(8, 1)
                stock.put(7, 5)
                stock.put(8, 2)
                stock.put(8, 3)
                stock.put(7, 6)
                stock.remove(8)
                stock.remove(7)
                self.assertEqual(("ADDED", 7, None, 5), next_change(one))
                self.assertEqual(("UPDATED", 7, 5, 6), next_change(one))
                self.assertEqual(("REMOVED", 7, 6, None), next_change(one))
                self.assertEqual(("ADDED", 8, None, 1), next_change(few))
                self.assertEqual(("UPDATED", 8, 1, 2), next_change(few))
                self.assertEqual(("REMOVED", 8, 2, None), next_change(few))
                self.assertTrue(one.empty() and few.empty())
                self.assertEqual([], lost)
            with self.assertRaises(LegioError) as invalid:
                stock.add_entry_listener(one.put, where="this =")
            self.assertEqual(400, invalid.exception.status)
            with self.assertRaises(LegioError) as denied:
                client.map("private").add_entry_listener(one.put)
            self.assertEqual(403, denied.exception.status)

    def test_followed_map(self):
        with Nuntius([self.url], token=self.writer) as client:
            self.assertIn(MAP_FOLLOW, client.capabilities())
            stock = client.map("ids", keys=INTEGER, values=LONG)
            stock.put(1, 5)
            stock.put(2, 50)
            calls = queue.Queue()

            def call(name):
                return lambda partition, *values: calls.put((name, *values))

            follower = {"on_" + name: call(name) for name in ("entry", "removed", "stale", "loaded")}
            with stock.follow("this = '5' or this = '6'", **follower):
                seen = [calls.get(timeout=20)]
                while seen[-1] != ("loaded", 0):
                    seen.append(calls.get(timeout=20))
                self.assertEqual([("entry", 1, 5)], [c for c in seen if c[0] != "loaded"])
                stock.put(2, 6)
                stock.put(2, 7)
                stock.remove(1)
                self.assertEqual(("entry", 2, 6), calls.get(timeout=10))
                self.assertEqual(("removed", 2), calls.get(timeout=10))
                self.assertEqual(("removed", 1), calls.get(timeout=10))
            stock.remove(2)
            with self.assertRaises(LegioError) as invalid:
                stock.follow("this =", **follower)
            self.assertEqual(400, invalid.exception.status)
            with self.assertRaises(LegioError) as denied:
                client.map("private").follow("*", **follower)
            self.assertEqual(403, denied.exception.status)

    def test_multimap(self):
        with Nuntius([self.url], token=self.writer) as client:
            self.assertIn(MULTIMAP, client.capabilities())
            towns = client.multi_map("cities")
            key = "été + /?%2F"
            for value in ("b", "", "東京\r\n"):
                self.assertTrue(towns.add(key, value))
            self.assertFalse(towns.add(key, "b"))
            self.assertEqual(["b", "", "東京\r\n"], towns.values(key))
            self.assertEqual(3, towns.count(key))
            with self.assertRaises(LegioError) as full:
                towns.add(key, "x" * (1 << 20))
            self.assertEqual(409, full.exception.status)
            self.assertTrue(towns.remove(key, "b"))
            self.assertFalse(towns.remove(key, "b"))
            self.assertEqual(["", "東京\r\n"], towns.remove_all(key))
            self.assertEqual([], towns.values(key))
            with self.assertRaises(LegioError) as denied:
                client.multi_map("private").values(key)
            self.assertEqual(403, denied.exception.status)

    def test_listeners_of_the_other_structures(self):
        with Nuntius([self.url], token=self.writer) as client:
            offered = {REPLICATED_ENTRY_LISTENER, QUEUE_ITEM_LISTENER, SET_ITEM_LISTENER}
            self.assertLessEqual(offered, client.capabilities())
            copy = client.replicated_map("ids", keys=INTEGER, values=LONG)
            jobs = client.queue("ids", 4, codec=INTEGER)
            tags = client.crdt_set("ids", INTEGER)
            seen = queue.Queue()

            def change():
                event = seen.get(timeout=10)
                return event.kind, event.value

            with copy.add_entry_listener(seen.put, 7):
                copy.put(8, 1)
                copy.put(7, 5)
                self.assertEqual(("ADDED", 5), change())
                copy.put(7, 5)
                copy.remove(7)
                self.assertEqual(("REMOVED", None), change())
            copy.remove(8)
            with jobs.add_item_listener(seen.put):
                jobs.offer(1)
                jobs.offer(2)
                jobs.poll()
                jobs.poll()
                self.assertEqual(
                    [("ADDED", 1), ("ADDED", 2), ("REMOVED", 1), ("REMOVED", 2)],
                    [change() for _ in range(4)],
                )
            with tags.add_item_listener(seen.put, include_value=False):
                tags.add(1)
                tags.add(1)
                tags.remove(1)
                self.assertEqual([("ADDED", None), ("REMOVED", None)], [change(), change()])
            self.assertTrue(seen.empty())
            for denied in (
                client.replicated_map("private").add_entry_listener,
                client.queue("private", 4).add_item_listener,
                client.crdt_set("private").add_item_listener,
            ):
                with self.assertRaises(LegioError) as refused:
                    denied(seen.put)
                self.assertEqual(403, refused.exception.status)

    def test_portable_compute(self):
        with Nuntius(self.url, token=self.writer) as client:
            calc = client.compute()
            cities = client.map("cities")
            cities.put("compute", "Par")
            self.assertEqual(
                "Par", calc.execute_on_key("cities", "compute", Processor("APPEND", "is")).previous
            )
            self.assertEqual("Paris", cities.get("compute"))
            page = calc.query(Query("cities", "__key = 'compute'", ["this"]))
            self.assertEqual("Paris", page.rows[0].values[0].value)
            with self.assertRaises(LegioError) as denied:
                client.open_session()
            self.assertEqual(403, denied.exception.status)
            cities.remove("compute")
        with Nuntius(self.url, token=self.operator) as client:
            client.map("prices").put_all({"id1": "42", "id2": "42"})
            self.assertEqual(1, client.compute().count("prices", "DISTINCT").count)
            self.assertEqual([], client.compute().applications())
            self.assertIsNone(client.compute().job("unknown"))
            self.assertIsNone(client.compute().task_status("unknown"))
            self.assertFalse(client.compute().cancel_task("unknown"))

    def _cluster(self):
        consumer = Path(os.environ["NUNTIUS_CONSUMER"])
        libs = Path("legio-server/build/install/legio-server/lib").resolve()
        source = consumer / "CpMembers.java"
        subprocess.run(
            [
                "javac",
                "-cp",
                str(libs / "*"),
                "-d",
                self.folder,
                source,
                consumer / "DeferredTask.java",
            ],
            check=True,
        )
        log = self.folder / "cp.log"
        with log.open("wb") as stream:
            server = subprocess.Popen(
                [
                    "java",
                    "-cp",
                    os.pathsep.join([str(self.folder), str(libs / "*")]),
                    "io.fginc.legio.server.CpMembers",
                ],
                cwd=self.folder,
                env={**os.environ, "LEGIO_HTTP_TOKEN": self.operator},
                stdin=subprocess.PIPE,
                stdout=stream,
                stderr=subprocess.STDOUT,
            )
        self.addCleanup(self.stop, server)
        self.addCleanup(server.stdin.close)
        deadline = time.monotonic() + 40
        while server.poll() is None and time.monotonic() < deadline:
            match = re.search(rb"CP ready on ports (\d+) (\d+)", log.read_bytes())
            if match:
                return tuple(f"http://127.0.0.1:{int(port)}" for port in match.groups())
            time.sleep(0.1)
        self.fail(log.read_text(errors="replace"))

    @unittest.skipUnless(os.getenv("NUNTIUS_CONSUMER"), "run clients/parity/consumer/verify.sh")
    def test_detached_handover(self):
        submitter, morning = self._cluster()

        def cli(url, *args):
            result = subprocess.run(
                [
                    "java",
                    "-cp",
                    "legio-cli/build/install/legio/lib/*",
                    "io.fginc.legio.cli.LegioCli",
                    "--server",
                    url,
                    "job",
                    *args,
                    "--json",
                ],
                env={**os.environ, "LEGIO_TOKEN": self.operator},
                text=True,
                capture_output=True,
                check=False,
                timeout=30,
            )
            self.assertEqual(0, result.returncode, result.stderr)
            return json.loads(result.stdout)

        # The submitting JVM exits while the task is waiting. Reconnect to a different member.
        receipt = cli(
            submitter,
            "detach",
            "night",
            "fixture-v1",
            "example.DeferredTask",
            "read=morning",
            "control=ops",
            "retain-ms=60000",
        )
        self.assertTrue(receipt["created"])
        with Nuntius(morning, token=self.operator) as client:
            calc = client.compute()
            replay = calc.submit_detached(
                "night", Task("fixture-v1", "example.DeferredTask"), ["morning"], ["ops"], 60000
            )
            self.assertFalse(replay.created)
            self.assertEqual(receipt["definition"], replay.definition)
            self.assertEqual(receipt["acceptedAt"], replay.accepted_at)
            with self.assertRaises(LegioError) as denied:
                calc.cancel("night")
            self.assertEqual(403, denied.exception.status)
            client.map("handover").put("release", "ok")
            deadline = time.monotonic() + 20
            while calc.job("night").state != "SUCCEEDED" and time.monotonic() < deadline:
                time.sleep(0.1)
            self.assertEqual("Paris\nété", calc.result("night").value)
        self.assertEqual(1, cli(morning, "status", "night")["steps"])
        self.assertEqual("Paris\nété", cli(morning, "result", "night"))
        self.assertTrue(cli(submitter, "remove", "night"))

    @unittest.skipUnless(os.getenv("NUNTIUS_CONSUMER"), "run clients/parity/consumer/verify.sh")
    def test_cp_session(self):
        url, _ = self._cluster()
        with Nuntius(url, token=self.operator) as client, client.open_session() as other:
            reference = client.atomic_reference("été/version", LONG)
            self.assertIsNone(reference.get())
            self.assertTrue(reference.compare_and_set(None, 7))
            self.assertFalse(reference.compare_and_set(None, 8))
            self.assertEqual(7, reference.get_and_set(None))
            reference.set(-9)
            self.assertEqual(-9, reference.get())
            latch = client.count_down_latch("été/étape")
            self.assertTrue(latch.wait(0))
            self.assertTrue(latch.try_set_count(2))
            self.assertFalse(latch.try_set_count(5))
            latch.count_down()
            self.assertEqual(1, latch.get_count())
            self.assertFalse(latch.wait(50))
            with ThreadPoolExecutor() as threads:
                waiting = threads.submit(latch.wait, 60_000)
                client.count_down_latch("été/étape").count_down()
                self.assertTrue(waiting.result(30))
            self.assertTrue(client.objects().destroy("atomic-reference", "été/version"))
            self.assertFalse(client.objects().destroy("atomic-reference", "été/version"))
            self.assertIsNone(reference.get())
            with client.open_session(lease_millis=2000) as owner:
                fence = owner.try_lock("stock")
                self.assertGreater(fence, 0)
                self.assertEqual(0, other.try_lock("stock"))
                self.assertTrue(owner.init_semaphore("seats", 1))
                self.assertTrue(owner.try_acquire("seats", 1))
                owner.renew()
                deadline = time.monotonic() + 10
                while other.is_locked("stock") and time.monotonic() < deadline:
                    time.sleep(0.1)
                with self.assertRaises(SessionLost):
                    owner.renew()
            self.assertGreater(other.try_lock("stock"), fence)
            self.assertEqual(1, other.available_permits("seats"))
            other.increase_permits("seats", 2)
            self.assertEqual(3, other.drain_permits("seats"))
            other.reduce_permits("seats", 1)
            self.assertEqual(-1, other.available_permits("seats"))
            other.release("seats", 3)
            self.assertEqual(2, other.available_permits("seats"))
            with self.assertRaises(LegioError):
                other.reduce_permits("seats", 3)
            self.assertEqual(2, other.add_and_get("count", 2))
            changes = [Update("m", "k", None, "Paris"), Update("n", "clé", None, "")]
            self.assertTrue(other.transact(changes))
            self.assertFalse(other.transact(changes))
            self.assertEqual("", other.map_get("n", "clé"))
            self.assertEqual("Paris", other.map_remove("m", "k"))
            settings = other.map("settings", TEXT, INTEGER)
            self.assertIsNone(settings.put_if_absent("clé", 5))
            self.assertEqual(5, settings.put_if_absent("clé", 6))
            settings.set("clé", 7)
            self.assertEqual("7", other.map_get("settings", "clé"))
            settings.delete("clé")
            self.assertEqual(0, settings.size())

    def test_structures_and_events(self):
        with Nuntius(self.url, token=self.operator) as client:
            total = client.counter("total")
            self.assertEqual(7, total.add_and_get(7))
            self.assertEqual((7, 8), (total.get_and_decrement(), total.subtract_and_get(-2)))
            session = total.session()
            self.assertEqual((8, 9), (session.get_and_increment(), session.get()))
            session.restart()
            self.assertEqual(9, session.get())
            with self.assertRaises(LegioError) as invalid:
                client._request("POST", "/structures/counter/total/sessionGet", "nonsense")
            self.assertEqual(400, invalid.exception.status)
            tasks = client.queue("tasks", 5)
            self.assertTrue(tasks.offer("Lyon"))
            self.assertEqual("Lyon", tasks.poll())
            self.assertIsNone(tasks.peek())
            narrow = client.queue("narrow", 1, codec=INTEGER)
            self.assertTrue(narrow.offer(-7, 1000))
            self.assertFalse(narrow.offer(8, 50))
            self.assertEqual("-7", client.queue("narrow", 1).poll())
            self.assertIsNone(narrow.poll(50))
            self.assertTrue(narrow.offer(9))
            objects = client.objects()
            self.assertIn("narrow", [o.name for o in objects.list("queue").objects])
            self.assertEqual(1, objects.statistics("queue", "narrow").cluster["elements"])
            self.assertTrue(objects.destroy("queue", "narrow"))
            self.assertFalse(objects.destroy("queue", "narrow"))
            self.assertIsNone(narrow.peek())
            numbers = client.crdt_set("numbers", INTEGER)
            self.assertTrue(numbers.add(-7))
            self.assertTrue(numbers.contains(-7))
            self.assertFalse(numbers.contains(8))
            self.assertEqual((1, [-7]), (numbers.size(), numbers.values()))
            ring = client.ring_buffer("ring", 2, codec=INTEGER)
            self.assertIn(RINGBUFFER, client.capabilities())
            self.assertEqual((0, 0), (ring.bounds().size, ring.read(0, 1, 50).next))
            first, second = ring.add(-7), ring.add(8)
            self.assertLess(first, second)
            self.assertEqual(RingBuffer.FULL, ring.add(9, "REFUSE"))
            batch = ring.read(RingBuffer.OLDEST, 10)
            self.assertEqual([(first, -7), (second, 8)], [(e.sequence, e.value) for e in batch.elements])
            third = client.ring_buffer("ring", 2).add("9")
            self.assertEqual(9, ring.read_one(batch.next, 1000).value)
            self.assertEqual((second, third), (ring.bounds().head, ring.bounds().tail))
            with self.assertRaises(SequenceGone) as gone:
                ring.read(first, 10)
            self.assertEqual((first, second), (gone.exception.requested, gone.exception.resume_at))
            with self.assertRaises(LegioError) as capacity:
                client.ring_buffer("ring", 3).bounds()
            self.assertEqual("Existing capacity is 2", capacity.exception.code)
            steps = client.list("steps", INTEGER)
            self.assertIn(LIST, client.capabilities())
            self.assertEqual([0, 1, 2], [steps.add(n) for n in (7, 7, -8)])
            steps.insert(1, 5)
            self.assertEqual((4, 5), (steps.size(), steps.get(1)))
            self.assertEqual(7, steps.set(0, 6))
            first = steps.page(limit=3)
            self.assertEqual([6, 5, 7], first.elements)
            steps.add(9)
            rest = steps.page(first.next)
            self.assertEqual(([-8, 9], None), (rest.elements, rest.next))
            self.assertEqual(5, steps.remove(1))
            with self.assertRaises(LegioError) as moved:
                steps.page(first.next)
            self.assertEqual(409, moved.exception.status)
            for outside in (lambda: steps.get(4), lambda: steps.insert(5, 1), lambda: steps.remove(4)):
                with self.assertRaises(LegioError) as refused:
                    outside()
                self.assertEqual(416, refused.exception.status)
            self.assertEqual(["6", "7", "-8", "9"], client.list("steps").page(limit=10000).elements)
            with client.topic("numbers", 4, codec=INTEGER).subscribe() as readings:
                client.topic("numbers", 4).publish("42")
                while (reading := readings.poll()) is None:
                    pass
                self.assertEqual((42, "MESSAGE"), (reading.value, reading.kind))
            cities = client.crdt_set("spots")
            self.assertTrue(cities.add("é\n"))
            self.assertEqual(["é\n"], cities.values())
            topic = client.topic("news", 5)
            topic.publish("Paris")
            topic.publish("Lyon")
            with topic.subscribe(1) as feed:
                for _ in range(40):
                    event = feed.poll()
                    if event is not None:
                        break
                self.assertIsNotNone(event)
                self.assertEqual("Lyon", event.value)
                self.assertEqual(2, event.cursor)
            with self.assertRaises(RuntimeError):
                feed.poll()
            self.assertIn(TOPIC_PUBLISH_ALL, client.capabilities())
            readings, seen, lost = client.topic("readings", 4, codec=INTEGER), queue.Queue(), []
            with readings.add_message_listener(seen.put, on_lost=lambda *loss: lost.append(loss)):
                self.assertEqual(0, readings.publish_async(-7).result(10))
                self.assertEqual(1, readings.publish_all_async([8, 9]).result(10))
                received = [seen.get(timeout=10) for _ in range(3)]
                self.assertEqual([(0, -7), (1, 8), (2, 9)], [(m.sequence, m.value) for m in received])
                self.assertEqual(3, readings.publish_all(range(10)))
                self.assertEqual((9, 6), (seen.get(timeout=10).sequence, lost[0][1]))
            with readings.add_message_listener(seen.put, cursor=12):
                while seen.get(timeout=10).cursor != 13:
                    pass
            observation = client.observe()
            local = observation.cluster_info().local()
            self.assertEqual(local, observation.info().local())
            self.assertEqual(local.uuid, observation.jvm_info(local).uuid)
            self.assertIsNotNone(observation.persistence().phase)
            self.assertEqual(local.uuid, observation.route("cities", "key").owner_uuid)
            self.assertEqual(local, client.admin().preview_maintenance(local).target)
            client.admin().set_attribute("site", "Lyon")
        with Nuntius(self.url, token=self.writer) as client:
            with self.assertRaises(LegioError) as error:
                client.admin().start_maintenance(local)
            self.assertEqual(403, error.exception.status)

    def test_file_round_trip(self):
        source, target = self.folder / "source", self.folder / "target"
        source.write_bytes(b"\x00\xff\n" * 100000)
        with Nuntius(self.url, token=self.operator) as client:
            self.assertEqual(300000, client.files("tree").upload("/sample", source))
            self.assertEqual(300000, client.files("tree").download("/sample", target))
            self.assertEqual(source.read_bytes(), target.read_bytes())


if __name__ == "__main__":
    unittest.main()
