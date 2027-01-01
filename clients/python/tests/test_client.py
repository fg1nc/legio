"""Exercise the installed client over a loopback socket without a running cluster."""

import tempfile
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from queue import Full
from threading import Event, Thread
from unittest.mock import patch

from legio_client import (
    ATOMIC_REFERENCE,
    COUNTER_SESSION,
    COUNT_DOWN_LATCH,
    CP_MAP_WRITES,
    CP_SEMAPHORE_PERMITS,
    DURABLE_TASKS,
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
    OBJECTS,
    QUEUE_ITEM_LISTENER,
    QUEUE_OFFER_WAIT,
    REPLICATED_ENTRY_LISTENER,
    RINGBUFFER,
    SCHEDULE,
    SCHEDULE_RUNS,
    SET_CONTAINS,
    SET_ITEM_LISTENER,
    SET_SIZE,
    TEXT,
    TOPIC_PUBLISH_ALL,
    UUID_TEXT,
    Codec,
    DurableRequest,
    Inventory,
    ItemEvent,
    Legio,
    LegioError,
    MapEvent,
    Nuntius,
    Processor,
    Ref,
    RingBuffer,
    Schedule,
    SequenceGone,
    SessionLost,
    StaleReplica,
    Statistics,
    SubmissionUnknown,
    Target,
    Task,
    TaskUnknown,
    TopicMessage,
    UnsupportedCapability,
)


class Handler(BaseHTTPRequestHandler):
    def respond(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.requests.append((self.command, self.path, self.headers, body))
        status, content, headers = (
            self.server.replies.pop(0) if self.server.replies else self.server.reply
        )
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(content)

    do_GET = do_PUT = do_POST = do_DELETE = respond

    def log_message(self, *args):
        pass


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=cls.server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(thread.join)
        cls.addClassCleanup(cls.server.shutdown)
        cls.url = f"http://127.0.0.1:{cls.server.server_port}/"

    def setUp(self):
        self.server.requests = []
        self.server.replies = []
        self.server.reply = 500, b"", {}
        self.client = Legio(self.url, timeout=2)

    def test_unknown_receipt_is_not_an_automatic_resubmission(self):
        with Nuntius(self.url) as client:
            task = Task("app", "example.Work")
            for code in (504, 200):
                self.server.reply = code, b"+", {}
                with self.assertRaises(SubmissionUnknown):
                    client.compute().submit_detached("mine", task)
            self.assertEqual(2, len(self.server.requests))
            self.server.reply = 409, b"Conflict", {}
            with self.assertRaises(LegioError) as conflict:
                client.compute().submit_detached("mine", task)
            self.assertEqual(409, conflict.exception.status)

    def test_a_task_whose_answer_is_lost_may_have_changed(self):
        ready = 200, b"READY", {"X-Legio-Capabilities": DURABLE_TASKS}
        with Nuntius(self.url) as client:
            tasks = client.compute()
            self.server.replies[:] = [ready, (200, b"~\n", {})]
            self.assertIsNone(tasks.task_status("mine"))
            changes = tasks.take_result, tasks.cancel_task, tasks.release_result
            for change in changes:
                for lost in ((504, b"", {}), (200, b"+", {})):
                    self.server.reply = lost
                    with self.assertRaises(TaskUnknown):
                        change("mine")
            self.server.reply = 504, b"", {}
            with self.assertRaises(SubmissionUnknown):
                tasks.submit_task("mine", Task("app", "example.Work"))
            self.server.reply = 409, b"Job failed", {}
            for call in (*changes, tasks.read_result, tasks.task_status):
                with self.assertRaises(LegioError) as refused:
                    call("mine")
                self.assertEqual(409, refused.exception.status)
        self.server.reply = 200, b"READY", {}
        with Nuntius(self.url) as client, self.assertRaises(UnsupportedCapability):
            client.compute().cancel_task("mine")

    def test_a_durable_batch_with_a_lost_answer_is_sent_again_unchanged(self):
        request = DurableRequest(
            "close", "app.Shock", 0, 9, "results", "a" * 64, {"seed": "42"}, ["positions/v1"]
        )
        with Nuntius(self.url) as client:
            self.server.reply = 504, b"", {}
            for _ in range(2):
                with self.assertRaises(SubmissionUnknown):
                    client.compute().submit_durable(request)
            self.server.reply = 400, b"Unknown parameter", {}
            with self.assertRaises(LegioError):
                client.compute().submit_durable(request)
            with self.assertRaises(ValueError):
                client.compute().freeze_code([])
        first, second, _ = self.server.requests
        self.assertEqual(first[3], second[3])
        self.assertIn(b"param.seed=42&source=positions%2Fv1&retain-ms=86400000", first[3])

    def test_put_encodes_segments_and_body_separately(self):
        self.server.reply = 201, b"", {}
        client = Legio(self.url, token="demo")
        client.put("é/a", "%2F+ /?", "\ufeff東京\r\n")
        method, path, headers, body = self.server.requests[0]
        self.assertEqual("PUT", method)
        self.assertEqual("/v1/maps/%C3%A9%2Fa/entries/%252F%2B%20%2F%3F", path)
        self.assertEqual("Bearer demo", headers["Authorization"])
        self.assertEqual("text/plain; charset=utf-8", headers["Content-Type"])
        self.assertEqual("\ufeff東京\r\n".encode(), body)

    def test_get_preserves_text_and_empty_values(self):
        for value in ("\ufeffParis\n東京\r\n", ""):
            self.server.reply = 200, value.encode(), {}
            self.assertEqual(value, self.client.get("cities", "FR"))
            method, _, headers, _ = self.server.requests[-1]
            self.assertEqual("GET", method)
            self.assertNotIn("Authorization", headers)
            self.assertNotIn("X-Legio-Consistency", headers)

    def test_only_not_found_means_missing(self):
        self.server.reply = 404, b'{"error":"not_found","extra":1}', {}
        self.assertIsNone(self.client.get("cities", "FR"))
        self.assertFalse(self.client.delete("cities", "FR"))
        with self.assertRaises(LegioError):
            self.client.put("cities", "FR", "")
        self.server.reply = 200, b"", {}
        self.assertTrue(self.client.delete("cities", "FR"))
        self.assertEqual("DELETE", self.server.requests[-1][0])

    def test_http_errors_are_not_retried_or_redirected(self):
        for status, body, code in (
            (302, b"", None),
            (401, b"Unauthorized", None),
            (403, b'{"error":"Forbidden"}', "Forbidden"),
            (404, b'{"error":"unknown_resource"}', "unknown_resource"),
            (404, b"<html>not found</html>", None),
            (409, b'{"error":"not_a_string"}', "not_a_string"),
            (414, b'{"error":"key_too_large"}', "key_too_large"),
            (503, b'{"error":"unavailable"}', "unavailable"),
        ):
            with self.subTest(status=status, body=body):
                self.server.reply = status, body, {"Location": self.url}
                before = len(self.server.requests)
                with self.assertRaises(LegioError) as raised:
                    self.client.get("cities", "FR")
                self.assertEqual(status, raised.exception.status)
                self.assertEqual(code, raised.exception.code)
                self.assertEqual(before + 1, len(self.server.requests))

    def test_write_failure_is_not_replayed(self):
        self.server.reply = 503, b'{"error":"unavailable"}', {}
        with self.assertRaises(LegioError):
            self.client.put("cities", "FR", "Paris")
        self.assertEqual(1, len(self.server.requests))

    def test_consistency_must_be_confirmed_even_for_missing_keys(self):
        header = "X-Legio-Consistency"
        for level in ("ONE", "QUORUM", "ALL", "AVAILABLE"):
            self.server.reply = 201, b"", {header: level}
            self.client.put("cities", "FR", "", consistency=level)
            self.assertEqual(level, self.server.requests[-1][2][header])
        for status, body in [(200, b"Paris"), (404, b'{"error":"not_found"}')]:
            for headers in ({}, {header: "ONE"}):
                self.server.reply = status, body, headers
                with self.assertRaises(LegioError) as raised:
                    self.client.get("cities", "FR", consistency="QUORUM")
                self.assertEqual("consistency_not_confirmed", raised.exception.code)

    def test_invalid_inputs_are_rejected_locally(self):
        for url in ("file:///tmp", "http://user:pass@host", "http://host/path", "http://host?q"):
            with self.assertRaises(ValueError):
                Legio(url)
        for key in ("", ".", "..", "a\x00", "\x9f"):
            with self.assertRaises(ValueError):
                self.client.get("cities", key)
        with self.assertRaises(ValueError):
            Legio(self.url, token="bad\r\ntoken")
        with self.assertRaises(ValueError):
            self.client.get("__legio.files", "k")
        with self.assertRaises(ValueError):
            self.client.delete("cities", "FR", consistency="any")
        with self.assertRaises(TypeError):
            self.client.put("cities", "FR", None)
        self.assertEqual([], self.server.requests)

    def test_nuntius_handles_only_optional_404s(self):
        with Nuntius(self.url) as client:
            cities = client.map("cities")
            self.server.reply = 404, b'{"error":"not_found"}', {}
            self.assertIsNone(cities.get("FR"))
            self.assertIsNone(cities.remove("FR"))
            with self.assertRaises(LegioError):
                client.compute().undeploy("app")
            self.assertEqual([], client.observe().map_names())
            with self.assertRaises(LegioError):
                cities.put("FR", "")
            self.server.reply = 404, b'{"error":"unknown_resource"}', {}
            with self.assertRaises(LegioError):
                cities.get("FR")
            self.server.reply = 200, b"Paris\n\n", {}
            self.assertEqual("Paris\n\n", cities.put("FR", "", 15))
            self.assertEqual("15", self.server.requests[-1][2]["X-Legio-Ttl-Millis"])
            self.assertEqual("Paris\n\n", cities.remove("FR"))
        with self.assertRaises(RuntimeError):
            client.reports().info()

    def test_download_preserves_target_on_incomplete_or_unverifiable_response(self):
        with tempfile.TemporaryDirectory() as folder, Nuntius(self.url) as client:
            target = Path(folder) / "data.bin"
            target.write_bytes(b"old")
            for headers in ({}, {"Content-Length": "10"}):
                self.server.reply = 200, b"short", headers
                with self.assertRaises(OSError):
                    client.files("tree").download("/sample", target)
                self.assertEqual(b"old", target.read_bytes())
                self.assertEqual([target], list(Path(folder).iterdir()))
            self.server.reply = 200, b"\x00\xff", {"Content-Length": "2"}
            self.assertEqual(2, client.files("tree").download("/sample", target))
            self.assertEqual(b"\x00\xff", target.read_bytes())

    def test_stream_resumes_only_complete_frames_and_stops_on_revocation(self):
        headers = {"Content-Type": "text/event-stream; charset=utf-8"}
        self.server.replies = [
            (
                200,
                b": ready\n\nid: 6\ndata: +Ng.+TUVTU0FHRQ.~.~.+c2l4.+LTE.+MA\n\nid: 7\ndata: partial\n",
                headers,
            ),
            (200, b"id: 7\r\ndata: +Nw.+TUVTU0FHRQ.~.~.+c2VwdApzZXZlbg.+LTE.+MA\r\n\r\n", headers),
            (403, b"Forbidden", {}),
        ]
        self.server.reply = 400, b"", {}
        messages = []
        with (
            Nuntius(self.url) as client,
            self.assertRaises(LegioError) as raised,
            client.topic("a+b", 4).subscribe() as feed,
        ):
            while True:
                event = feed.poll()
                if event:
                    messages.append(event.value)
        self.assertEqual(403, raised.exception.status)
        self.assertEqual(["six", "sept\nseven"], messages)
        self.assertEqual(
            [None, "6", "7"], [r[2].get("Last-Event-ID") for r in self.server.requests]
        )

    def test_a_topic_listener_resumes_after_the_last_message(self):
        from legio_client.compute import _record

        def frame(cursor, kind, value, count=0):
            event = _record(cursor, kind, None, None, value, -1, count)
            return f"id: {cursor}\ndata: {event}\n\n".encode()

        stream = {"Content-Type": "text/event-stream"}
        self.server.replies = [
            (429, b"", {}),
            (200, b"id: 4\n: ready\n\n", stream),
            (200, frame(5, "MESSAGE", "7") + frame(6, "MESSAGE", "six"), stream),
            (503, b"", {}),
            (429, b"", {}),
            (200, frame(9, "LOST", None, 3) + frame(10, "MESSAGE", "8"), stream),
            (403, b"", {}),
        ]
        seen, ended = [], Event()

        def on_message(message):
            seen.append(message)
            raise ValueError("A failing callback does not stop the messages")

        with Nuntius(self.url) as client, self.assertLogs("legio_client", "ERROR"):
            topic = client.topic("news", 4, codec=INTEGER)
            with topic.add_message_listener(
                on_message,
                on_lost=lambda *loss: seen.append(loss),
                on_end=lambda error: (seen.append(error.status), ended.set()),
            ):
                self.assertTrue(ended.wait(15))
        first, last = TopicMessage(4, 7), TopicMessage(9, 8)
        self.assertEqual([first, (6, 1), (9, 3), last, 403], seen)
        self.assertEqual((5, 10), (first.cursor, last.cursor))
        self.assertEqual(
            [None, None, "4", "6", "6", "6", "10"],
            [r[2].get("Last-Event-ID") for r in self.server.requests],
        )

    def test_a_topic_listener_moves_to_a_ready_server(self):
        ready = 200, b"", {"X-Legio-Protocol": "nuntius/1"}
        stream = 200, b"id: 3\n: ready\n\n", {"Content-Type": "text/event-stream"}
        urls = [self.url, self.url.replace("127.0.0.1", "localhost")]
        gone = 503, b"", {}
        self.server.replies = [ready, stream, gone, gone, gone, ready, stream, ready, (401, b"", {})]
        ended = Event()
        with (
            Nuntius(urls) as client,
            client.topic("news", 4).add_message_listener(print, 3, on_end=lambda e: ended.set()),
        ):
            self.assertTrue(ended.wait(15))
        self.assertEqual([], self.server.replies)
        with Nuntius(self.url) as client:
            for refused in (400, 401):
                self.server.reply = refused, b"", {}
                with self.assertRaises(LegioError) as error:
                    client.topic("news", 4).add_message_listener(print)
                self.assertEqual(refused, error.exception.status)
            with self.assertRaises(ValueError):
                client.topic("news", 4).add_message_listener(print, -2)

    def test_publications_without_waiting_keep_their_order_and_are_bounded(self):
        self.server.reply = 200, b"7\n", {}
        gate = Event()
        with Nuntius(self.url) as client:
            topic = client.topic("news", 4, codec=INTEGER)
            first = topic.publish_async(0)
            first.add_done_callback(lambda _: gate.wait(10))
            sent = [topic.publish_async(i) for i in range(1, 5)]
            sent.append(topic.publish_all_async([5, 6]))
            self.assertEqual(7, first.result(10))
            # The callback above holds the worker: the rest waits, up to the bound.
            waiting = [topic.publish_async(9) for _ in range(1018)]
            with self.assertRaises(Full):
                topic.publish_async(9).result(0)
            for future in waiting:
                future.cancel()
            gate.set()
            self.assertEqual([7] * 5, [future.result(10) for future in sent])
            for refused in ("7", 2**31):
                with self.assertRaises(ValueError):
                    topic.publish_async(refused)
                with self.assertRaises(ValueError):
                    topic.publish_all_async([1, refused])
            with self.assertRaises(ValueError):
                topic.publish_all(range(65))
            with self.assertRaises(ValueError):
                client.topic("text", 4).publish_async("\ud800")
            self.server.reply = 503, b"", {}
            with self.assertRaises(LegioError):
                topic.publish_async(1).result(10)
        with self.assertRaises(RuntimeError):
            topic.publish_async(1).result(10)
        bodies = [r[3] for r in self.server.requests]
        self.assertEqual([b"0", b"1", b"2", b"3", b"4", b"+NQ.+Ng"], bodies[:6])

    def test_stream_does_not_retry_invalid_fields_or_cursors(self):
        headers = {"Content-Type": "text/event-stream"}
        self.server.reply = 200, b"id: bad\ndata: event\n\n", headers
        with Nuntius(self.url) as client:
            with self.assertRaises(ValueError), client.watch("cities") as feed:
                feed.poll()
            self.server.reply = 200, b"id: 3\ndata: message\n\n", headers
            with self.assertRaises(ValueError), client.watch("cities") as feed:
                feed.poll()
        self.assertEqual(2, len(self.server.requests))

    def test_codecs_and_limits_fail_before_io(self):
        with Nuntius(self.url) as client:
            ids = client.map("ids", keys=INTEGER, values=LONG)
            for key in (True, 2**31, -(2**31) - 1):
                with self.assertRaises(ValueError):
                    ids.get(key)
            with self.assertRaises(ValueError):
                ids.put_all({1: 0, 2: 2**63})
            with self.assertRaises(ValueError):
                ids.get_all(range(65))
            with self.assertRaises(ValueError):
                ids.remove_all([2, 2])
            for limit in (0, -1, 65, True):
                with self.assertRaises(ValueError):
                    ids.page(None, limit)
            with self.assertRaises(TypeError):
                ids.remove(1, None)
            with self.assertRaises(TypeError):
                ids.replace(1, 2, None)
            with self.assertRaises(ValueError):
                client.map("ids", keys=Codec(lambda k: "x", str)).put_all({1: "", 2: ""})
            replica = client.replicated_map("copy")
            for operation in (
                "get_all",
                "put_all",
                "remove_all",
                "execute_on_entries",
                "put_if_absent",
                "set_ttl",
                "evict",
                "evict_all",
                "put_transient",
                "flush",
                "load_all",
                "replace",
                "page",
            ):
                self.assertFalse(hasattr(replica, operation))
        self.assertEqual([], self.server.requests)

    def test_builtin_codecs_require_canonical_text(self):
        from uuid import UUID

        value = UUID("a931c69e-d5de-421f-8fd1-9af47a561f34")
        self.assertEqual(value, UUID_TEXT.decode(UUID_TEXT.encode(value)))
        with self.assertRaises(ValueError):
            UUID_TEXT.decode(str(value).upper())
        for data in ("-0", "01", "+4", " 12"):
            with self.assertRaises(ValueError):
                INTEGER.decode(data)

    def test_batch_checks_reply_and_consistency(self):
        with Nuntius(self.url) as client:
            self.server.reply = 200, b"YQ:MQ\n", {}
            with self.assertRaises(LegioError) as raised:
                client.map("names", "ALL").get_all(["a"])
            self.assertEqual("consistency_not_confirmed", raised.exception.code)
            with self.assertRaises(ValueError):
                client.map("names").remove_all(["other"])
            self.server.reply = 200, b"\nYQ:MQ\nYg:Mg\n", {}
            with self.assertRaises(ValueError):
                client.map("names").page(None, 1)
        self.assertEqual(3, len(self.server.requests))

    def test_job_progress_keeps_step_counts_and_due_time_distinct(self):
        from legio_client.compute import _record

        row = _record("run", None, None, "RUNNING", "node", 3, 1, 2, 12345, None)
        self.server.reply = 200, _record(row).encode(), {}
        with Nuntius(self.url) as client:
            job = client.compute().job("run")
        self.assertEqual((1, 2, 12345), (job.completed_steps, job.steps, job.due_millis))
        self.assertIsNone(job.error)

    def test_schedules_and_their_runs(self):
        from legio_client.compute import _record

        task = Task("app", "example.Task")
        with Nuntius(self.url) as client:
            compute = client.compute()
            self.server.reply = 200, _record("true").encode(), {}
            for when, path, text in (
                ("*/5 * * * *", "/portable/compute/schedule", "*/5 * * * *"),
                (Schedule.cron("0 */5 * * * *"), "/portable/schedule/add", "0 */5 * * * *"),
                (Schedule.after(1500), "/portable/schedule/add", "@once PT1.5S"),
                (Schedule.fixed_rate(60_000), "/portable/schedule/add", "@rate PT1M PT0S"),
                (Schedule.fixed_delay(1000, 7_200_010), "/portable/schedule/add", "@delay PT1S PT2H0.01S"),
            ):
                self.assertIs(True, compute.schedule("id", when, task))
                method, sent, _, body = self.server.requests[-1]
                self.assertEqual(("POST", path), (method, sent))
                self.assertEqual(_record("id", text, task._wire()).encode(), body)
            lines = _record(1, 1000, 1200, 1300, "node", "42", "false", None)
            lines += "\n" + _record(2, 2000, 2100, 0, "node", None, "false", None)
            self.server.reply = 200, lines.encode(), {}
            first, second = compute.runs("id")
            self.assertEqual((1, 1000, "42", None), (first.attempt, first.due_millis, first.result, first.error))
            self.assertEqual((0, False), (second.ended_millis, second.result_omitted))
            sent = len(self.server.requests)
            for wrong in (
                lambda: Schedule.after(-1),
                lambda: Schedule.after(1.5),
                lambda: Schedule.after(3650 * 86_400_000 + 1),
                lambda: Schedule.fixed_rate(999),
                lambda: Schedule.fixed_delay(999),
                lambda: Schedule.fixed_delay(1000, -1),
                lambda: Schedule.cron(" "),
                lambda: Schedule.cron("@rate PT5S PT0S"),
            ):
                with self.assertRaises(ValueError):
                    wrong()
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for capability, call in (
                    (SCHEDULE, lambda: compute.schedule("id", Schedule.after(0), task)),
                    (SCHEDULE_RUNS, lambda: compute.runs("id")),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(capability, refused.exception.capability)
            self.assertEqual(sent + 4, len(self.server.requests))

    def test_invalid_map_writes_are_rejected_before_io(self):
        with Nuntius(self.url) as client:
            with self.assertRaises(TypeError):
                client.replicated_map("cities").put("FR", "Paris", 10)
            for ttl in (-1, 2**63, 1.5, True):
                with self.assertRaises(ValueError):
                    client.map("cities").put("FR", "Paris", ttl)
                with self.assertRaises(ValueError):
                    client.map("cities").put_if_absent("FR", "Paris", ttl)
                with self.assertRaises(ValueError):
                    client.map("cities").set_ttl("FR", ttl)
                with self.assertRaises(ValueError):
                    client.map("cities").put("FR", "Paris", 0, ttl)
                with self.assertRaises(ValueError):
                    client.map("cities").put_if_absent("FR", "Paris", 0, ttl)
            with self.assertRaises(ValueError):
                client.map("cities").set_ttl("FR", None)
            for write in (client.map("cities").put, client.map("cities").put_if_absent):
                with self.assertRaises(ValueError):
                    write("FR", "Paris", max_idle_millis=10)
            with self.assertRaises(TypeError):
                client.map("cities").replace("FR", None)
        self.assertEqual([], self.server.requests)

    def test_pool_selects_before_sending_and_pins_the_session(self):
        from legio_client.compute import _record

        with HTTPServer(("127.0.0.1", 0), Handler) as backup:
            thread = Thread(target=backup.serve_forever, args=(0.01,), daemon=True)
            thread.start()
            try:
                backup.requests = []
                ready = (200, b"READY", {"X-Legio-Protocol": "nuntius/1"})
                down = (503, b"", {})
                ok = (200, b"", {})
                ticket = _record("a4232bd5-bbb8-40b5-a759-848c474c1c23").encode()
                self.server.replies = [
                    ready,
                    (200, ticket, {}),
                    down,
                    ok,
                    ok,
                    ready,
                    (200, b"a", {}),
                ]
                backup.replies = [ready, (200, b"b", {}), ready, down, down]
                urls = [self.url, f"http://127.0.0.1:{backup.server_port}"]
                with Nuntius(urls, token="secret") as client:
                    cities = client.map("cities")
                    with client.open_session() as session:
                        self.assertEqual("b", cities.get("FR"))
                        session.renew()
                    with self.assertRaises(LegioError):
                        cities.put("FR", "Paris")
                    self.assertEqual("a", cities.get("FR"))
                self.assertEqual(
                    [
                        "/health/ready",
                        "/portable/cp/open",
                        "/health/ready",
                        "/portable/cp/renew",
                        "/portable/cp/close",
                        "/health/ready",
                        "/v1/maps/cities/entries/FR",
                    ],
                    [request[1] for request in self.server.requests],
                )
                self.assertEqual(
                    ["GET", "GET", "GET", "PUT", "GET"], [r[0] for r in backup.requests]
                )
                for _, path, headers, _ in self.server.requests + backup.requests:
                    auth = None if path == "/health/ready" else "Bearer secret"
                    self.assertEqual(auth, headers.get("Authorization"))
            finally:
                backup.shutdown()
                thread.join()

    def test_capabilities_are_read_without_the_token(self):
        with Nuntius(self.url, token="secret") as client:
            for status in (200, 503):
                names = f"{MAP_PUT_IF_ABSENT_TTL}, later/2,"
                self.server.reply = status, b"", {"X-Legio-Capabilities": names}
                self.assertEqual({MAP_PUT_IF_ABSENT_TTL, "later/2"}, client.capabilities())
            self.server.reply = 200, b"", {}
            self.assertEqual(frozenset(), client.capabilities())
            self.server.reply = 403, b"", {}
            with self.assertRaises(LegioError):
                client.capabilities()
        for _, path, headers, _ in self.server.requests:
            self.assertEqual(("/health/ready", None), (path, headers.get("Authorization")))

    def test_an_older_server_refuses_a_lifetime_without_writing(self):
        with Nuntius(self.url) as client:
            for status in (404, 405):
                self.server.reply = status, b"", {}
                with self.assertRaises(UnsupportedCapability) as refused:
                    client.map("cities").put_if_absent("FR", "Paris", 1000)
                self.assertEqual(MAP_PUT_IF_ABSENT_TTL, refused.exception.capability)
        self.assertEqual(
            {("PUT", "/map-ops/cities/putIfAbsentTtl/FR")},
            {(method, path) for method, path, _, _ in self.server.requests},
        )

    def test_an_older_server_refuses_the_optional_services(self):
        with Nuntius(self.url) as client:
            jobs, tags = client.queue("jobs", 2), client.crdt_set("tags")
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for capability, call in (
                    (QUEUE_OFFER_WAIT, lambda: jobs.offer("a", 0)),
                    (SET_CONTAINS, lambda: tags.contains("a")),
                    (SET_SIZE, tags.size),
                    (TOPIC_PUBLISH_ALL, lambda: client.topic("news", 2).publish_all(["a"])),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(capability, refused.exception.capability)
                with self.assertRaises(LegioError):
                    jobs.offer("a")
            for wait in (-1, 300001):
                with self.assertRaises(ValueError):
                    jobs.offer("a", wait)
        self.assertEqual(
            {
                ("POST", "/structures/queue/jobs/offerWait?capacity=2&timeoutMillis=0"),
                ("POST", "/structures/queue/jobs/offer?capacity=2"),
                ("POST", "/structures/set/tags/contains"),
                ("GET", "/structures/set/tags/size"),
                ("POST", "/structures/topic/news/publishAll?capacity=2"),
            },
            {(method, path) for method, path, _, _ in self.server.requests},
        )

    def test_counter_arithmetic_wraps_like_the_server(self):
        with Nuntius(self.url) as client:
            total = client.counter("total")
            self.server.reply = 200, b"-9223372036854775808\n", {}
            self.assertEqual(2**63 - 1, total.get_and_increment())
            self.assertEqual(-(2**63), total.subtract_and_get(-(2**63)))
            self.server.reply = 200, b"4\n", {}
            self.assertEqual(
                (5, 9, -1),
                (
                    total.get_and_decrement(),
                    total.get_and_subtract(5),
                    total.get_and_add(5),
                ),
            )
            self.assertEqual(4, total.subtract_and_get(3))
            with self.assertRaises(ValueError):
                total.subtract_and_get(2**63)
        self.assertEqual(
            [b"1", b"-9223372036854775808", b"-1", b"-5", b"5", b"-3"],
            [body for _, _, _, body in self.server.requests],
        )

    def test_a_counter_session_moves_only_to_a_server_that_has_seen_as_much(self):
        from legio_client.compute import _record

        ready = 200, b"", {"X-Legio-Protocol": "nuntius/1", "X-Legio-Capabilities": COUNTER_SESSION}
        stale = 412, b'{"error":"stale_replica"}', {}
        urls = [self.url, self.url.replace("127.0.0.1", "localhost")]
        with Nuntius(urls) as client:
            session = client.counter("total").session()
            self.server.replies = [ready, (200, _record("5", "seen").encode(), {})]
            self.assertEqual(5, session.add_and_get(5))
            # The first server is late, the second one runs the addition.
            self.server.replies = [ready, stale, ready, (200, _record("6", "more").encode(), {})]
            self.assertEqual(5, session.get_and_increment())
            self.server.replies = [ready, stale, ready, stale]
            with self.assertRaises(StaleReplica) as late:
                session.get()
            self.assertEqual("total", late.exception.counter)
            # Another failure ends the search: the addition may have been applied.
            self.server.replies = [ready, (503, b"", {})]
            with self.assertRaises(LegioError):
                session.increment_and_get()
            self.assertEqual([], self.server.replies)
            session.restart()
            self.server.replies = [ready, (200, _record("1", "new").encode(), {})]
            self.assertEqual(1, session.get())
        sent = [(path, body) for method, path, _, body in self.server.requests if method == "POST"]
        base = "/structures/counter/total/"
        self.assertEqual(
            [
                (base + "sessionAdd?delta=5", b""),
                (base + "sessionAdd?delta=1", b"seen"),
                (base + "sessionAdd?delta=1", b"seen"),
                (base + "sessionGet", b"more"),
                (base + "sessionGet", b"more"),
                (base + "sessionAdd?delta=1", b"more"),
                (base + "sessionGet", b""),
            ],
            sent,
        )

    def test_a_single_server_refuses_a_counter_session(self):
        with Nuntius(self.url) as client:
            session = client.counter("total").session()
            for status in (404, 405):
                self.server.reply = status, b"", {}
                with self.assertRaises(UnsupportedCapability) as refused:
                    session.increment_and_get()
                self.assertEqual(COUNTER_SESSION, refused.exception.capability)
            self.server.reply = 412, b"", {}
            self.server.requests = []
            with self.assertRaises(StaleReplica):
                session.get()
            self.assertEqual(1, len(self.server.requests))

    def test_a_session_changes_the_permits_of_a_semaphore(self):
        opened = 200, b"+MDAwMDAwMDAtMDAwMC0wMDAwLTAwMDAtMDAwMDAwMDAwMDAx\n", {}
        with Nuntius(self.url) as client:
            self.server.reply = opened
            session = client.open_session()
            self.server.reply = 200, b"+Mw\n", {}
            self.assertEqual(3, session.drain_permits("seats"))
            self.server.reply = 200, b"+dHJ1ZQ\n", {}
            self.assertTrue(session.try_acquire("seats", timeout_millis=5))
            self.server.reply = 200, b"", {}
            session.increase_permits("seats", 2)
            session.reduce_permits("seats", 0)
            session.release("seats")
            sent = len(self.server.requests)
            for change in (session.increase_permits, session.reduce_permits):
                with self.assertRaises(ValueError):
                    change("seats", -1)
            self.assertEqual(sent, len(self.server.requests))
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for call in (
                    lambda: session.drain_permits("seats"),
                    lambda: session.increase_permits("seats", 1),
                    lambda: session.reduce_permits("seats", 1),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(CP_SEMAPHORE_PERMITS, refused.exception.capability)
            self.server.reply = 409, b"", {}
            with self.assertRaises(LegioError):
                session.reduce_permits("seats", 9)
            self.server.reply = 410, b"", {}
            with self.assertRaises(SessionLost):
                session.drain_permits("seats")
        self.assertEqual(
            [
                ("/portable/cp-semaphore/drain", b"+c2VhdHM"),
                ("/portable/cp/try-acquire", b"+c2VhdHM.+MQ.+NQ"),
                ("/portable/cp-semaphore/increase", b"+c2VhdHM.+Mg"),
                ("/portable/cp-semaphore/reduce", b"+c2VhdHM.+MA"),
                ("/portable/cp/release", b"+c2VhdHM.+MQ"),
            ],
            [(path, body) for _, path, _, body in self.server.requests[1:6]],
        )

    def test_a_ring_buffer_reads_by_sequence(self):
        with Nuntius(self.url) as client:
            readings = client.ring_buffer("readings", 3, codec=INTEGER)
            self.assertEqual(("readings", 3), (readings.name(), readings.capacity()))
            self.server.replies = [(200, b"117440512\n", {}), (200, b"-1\n", {})]
            self.assertEqual(117440512, readings.add(-7))
            self.assertEqual(RingBuffer.FULL, readings.add(8, "REFUSE"))
            # 11, 9, "-7", 10, "42"
            batch = b"+MTE.+OQ.+LTc.+MTA.+NDI\n"
            self.server.replies = [(200, batch, {}), (200, b"+NQ\n", {}), (200, b"+NQ\n", {})]
            found = readings.read(RingBuffer.OLDEST, 2)
            self.assertEqual([(9, -7), (10, 42)], [(e.sequence, e.value) for e in found.elements])
            self.assertEqual(11, found.next)
            empty = readings.read(5, 2, 1500)
            self.assertEqual(([], 5), (empty.elements, empty.next))
            self.assertIsNone(readings.read_one(5))
            # 9, 10, 2
            self.server.reply = 200, b"+OQ.+MTA.+Mg\n", {}
            bounds = readings.bounds()
            self.assertEqual((9, 10, 2, 11), (bounds.head, bounds.tail, bounds.size, bounds.next()))
            # 5, 9, 9
            self.server.reply = 410, b"+NQ.+OQ.+OQ\n", {}
            with self.assertRaises(SequenceGone) as gone:
                readings.read_one(5)
            error = gone.exception
            self.assertEqual((5, 9, 9), (error.requested, error.oldest, error.resume_at))
            self.assertEqual(410, error.status)
            self.server.reply = 400, b'{"error":"Existing capacity is 4"}', {}
            with self.assertRaises(LegioError) as other:
                readings.bounds()
            self.assertEqual("Existing capacity is 4", other.exception.code)
            sent = len(self.server.requests)
            for refused in (
                lambda: client.ring_buffer("readings", 0),
                lambda: client.ring_buffer("readings", 10001),
                lambda: client.ring_buffer("__legio.files", 1),
                lambda: readings.read(-2, 1),
                lambda: readings.read(0, 0),
                lambda: readings.read(0, 1, 300001),
                lambda: readings.add("7"),
            ):
                with self.assertRaises(ValueError):
                    refused()
            with self.assertRaises(KeyError):
                readings.add(7, "BLOCK")
            self.assertEqual(sent, len(self.server.requests))
        base = "/structures/ringbuffer/readings/"
        self.assertEqual(
            [
                ("POST", base + "add?ringCapacity=3&overflow=overwrite", b"-7"),
                ("POST", base + "add?ringCapacity=3&overflow=refuse", b"8"),
                ("GET", base + "read?ringCapacity=3&from=-1&max=2&format=fields", b""),
                (
                    "GET",
                    base + "read?ringCapacity=3&from=5&max=2&format=fields&timeoutMillis=1500",
                    b"",
                ),
                ("GET", base + "read?ringCapacity=3&from=5&max=1&format=fields", b""),
                ("GET", base + "bounds?ringCapacity=3&format=fields", b""),
            ],
            [(method, path, body) for method, path, _, body in self.server.requests[:6]],
        )

    def test_a_ring_buffer_needs_a_server_that_offers_it(self):
        with Nuntius(self.url) as client:
            readings = client.ring_buffer("readings", 3)
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for call in (
                    lambda: readings.add("a"),
                    lambda: readings.read(0, 1),
                    lambda: readings.read_one(0, 0),
                    readings.bounds,
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(RINGBUFFER, refused.exception.capability)

    def test_a_session_writes_a_map_without_reading_it_first(self):
        opened = 200, b"+MDAwMDAwMDAtMDAwMC0wMDAwLTAwMDAtMDAwMDAwMDAwMDAx\n", {}
        with Nuntius(self.url) as client:
            self.server.reply = opened
            session = client.open_session()
            settings = session.map("settings", TEXT, INTEGER)
            self.server.reply = 200, b"~\n", {}
            self.assertIsNone(settings.put_if_absent("day", 5))
            self.server.reply = 200, b"+NQ\n", {}
            self.assertEqual(5, settings.put_if_absent("day", 6))
            self.assertEqual("5", session.map_put_if_absent("settings", "day", "6"))
            self.server.reply = 200, b"", {}
            settings.set("day", 7)
            settings.delete("day")
            session.map_set("settings", "day", "")
            session.map_delete("settings", "day")
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for call in (
                    lambda: settings.put_if_absent("day", 1),
                    lambda: settings.set("day", 1),
                    lambda: settings.delete("day"),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(CP_MAP_WRITES, refused.exception.capability)
            self.server.reply = 503, b"", {}
            with self.assertRaises(LegioError):
                settings.set("day", 1)
            self.server.reply = 410, b"", {}
            with self.assertRaises(SessionLost):
                settings.delete("day")
        self.assertEqual(
            [
                ("/portable/cp-map/put-if-absent", b"+c2V0dGluZ3M.+ZGF5.+NQ"),
                ("/portable/cp-map/put-if-absent", b"+c2V0dGluZ3M.+ZGF5.+Ng"),
                ("/portable/cp-map/put-if-absent", b"+c2V0dGluZ3M.+ZGF5.+Ng"),
                ("/portable/cp-map/set", b"+c2V0dGluZ3M.+ZGF5.+Nw"),
                ("/portable/cp-map/delete", b"+c2V0dGluZ3M.+ZGF5"),
                ("/portable/cp-map/set", b"+c2V0dGluZ3M.+ZGF5.+"),
                ("/portable/cp-map/delete", b"+c2V0dGluZ3M.+ZGF5"),
            ],
            [(path, body) for _, path, _, body in self.server.requests[1:8]],
        )

    def test_a_list_is_read_and_changed_by_index(self):
        with Nuntius(self.url) as client:
            steps = client.list("steps", INTEGER)
            self.assertEqual("steps", steps.name())
            replies = [b"4\n", b"2\n", b"-7\n", b"8\n", b"9\n", b"3\n"]
            # "2.1f", "-7", "42", then the last page: null, "8"
            replies += [b"+Mi4xZg.+LTc.+NDI\n", b"~.+OA\n", b"~\n"]
            self.server.replies = [(200, reply, {}) for reply in replies]
            self.assertEqual(4, steps.add(-7))
            steps.insert(2, 8)
            self.assertEqual((-7, 8, 9), (steps.get(0), steps.set(1, 5), steps.remove(2)))
            self.assertEqual(3, steps.size())
            first = steps.page(limit=2)
            self.assertEqual(([-7, 42], "2.1f"), (first.elements, first.next))
            last = steps.page(first.next, 10000)
            self.assertEqual(([8], None), (last.elements, last.next))
            empty = steps.page()
            self.assertEqual(([], None), (empty.elements, empty.next))
            for status, call in (
                (416, lambda: steps.get(9)),
                (409, lambda: steps.add(1)),
                (409, lambda: steps.page("2.1f")),
            ):
                self.server.reply = status, b'{"error":"why"}', {}
                with self.assertRaises(LegioError) as refused:
                    call()
                self.assertEqual((status, "why"), (refused.exception.status, refused.exception.code))
            sent = len(self.server.requests)
            for error, refused_here in (
                (IndexError, lambda: steps.get(-1)),
                (IndexError, lambda: steps.insert(-1, 5)),
                (IndexError, lambda: steps.set(1 << 31, 5)),
                (IndexError, lambda: steps.remove(-1)),
                (ValueError, lambda: steps.page("")),
                (ValueError, lambda: steps.page(limit=0)),
                (ValueError, lambda: steps.page(limit=10001)),
                (ValueError, lambda: steps.add("7")),
                (ValueError, lambda: client.list("__legio.files")),
            ):
                with self.assertRaises(error):
                    refused_here()
            self.assertEqual(sent, len(self.server.requests))
        base = "/structures/list/steps/"
        self.assertEqual(
            [
                ("POST", base + "add", b"-7"),
                ("POST", base + "insert?index=2", b"8"),
                ("GET", base + "get?index=0", b""),
                ("POST", base + "set?index=1", b"5"),
                ("POST", base + "remove?index=2", b""),
                ("GET", base + "size", b""),
                ("GET", base + "page?limit=2&format=fields", b""),
                ("GET", base + "page?limit=10000&format=fields&cursor=2.1f", b""),
            ],
            [(method, path, body) for method, path, _, body in self.server.requests[:8]],
        )

    def test_a_list_needs_a_server_that_offers_it(self):
        with Nuntius(self.url) as client:
            steps = client.list("steps")
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for call in (
                    lambda: steps.add("a"),
                    lambda: steps.insert(0, "a"),
                    lambda: steps.get(0),
                    lambda: steps.set(0, "a"),
                    lambda: steps.remove(0),
                    steps.size,
                    steps.page,
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(LIST, refused.exception.capability)

    def test_codecs_translate_the_elements_of_services(self):
        with Nuntius(self.url) as client:
            jobs = client.queue("jobs", 2, codec=INTEGER)
            tags = client.crdt_set("tags", INTEGER)
            self.server.reply = 200, b"-7\n", {}
            self.assertEqual((-7, -7), (jobs.peek(), jobs.poll()))
            self.server.reply = 204, b"", {}
            self.assertIsNone(jobs.poll())
            self.server.reply = 200, b"+7\n", {}
            with self.assertRaises(ValueError):
                jobs.poll()
            # Two fields: "-7" and "+7", a text the codec would never write.
            self.server.reply = 200, b"+LTc\n", {}
            self.assertEqual([-7], tags.values())
            self.server.reply = 200, b"+LTc.+Kzc\n", {}
            with self.assertRaises(ValueError):
                tags.values()
            sent = len(self.server.requests)
            for refused in ("7", 2**31):
                with self.assertRaises(ValueError):
                    jobs.offer(refused)
            self.assertEqual(sent, len(self.server.requests))

    def test_an_older_server_refuses_an_idle_limit_and_a_new_lifetime(self):
        with Nuntius(self.url) as client:
            cities = client.map("cities")
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for capability, call in (
                    (MAP_MAX_IDLE, lambda: cities.put("FR", "Paris", 1000, 500)),
                    (MAP_MAX_IDLE, lambda: cities.put_if_absent("FR", "Paris", 1000, 500)),
                    (MAP_SET_TTL, lambda: cities.set_ttl("FR", 1000)),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(capability, refused.exception.capability)

    def test_operations_on_matching_entries(self):
        with Nuntius(self.url) as client:
            cities = client.map("cities", "ALL")
            self.server.reply = 200, b"12\n", {"X-Legio-Consistency": "ALL"}
            self.assertEqual(12, cities.remove_all(where="this = 'é'"))
            self.assertEqual(12, cities.execute_on_entries(Processor("SET", "x"), "*"))
            sent = len(self.server.requests)
            for invalid in (
                cities.remove_all,  # never the whole map by omission
                lambda: cities.remove_all(["FR"], where="*"),
                lambda: cities.remove_all(where=" "),
                lambda: cities.remove_all(where="x" * 4097),
                lambda: cities.execute_on_entries(Processor("REMOVE"), ""),
            ):
                with self.assertRaises(ValueError):
                    invalid()
            self.assertEqual(sent, len(self.server.requests))
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for capability, call in (
                    (MAP_REMOVE_ALL_PREDICATE, lambda: cities.remove_all(where="*")),
                    (
                        MAP_EXECUTE_ON_ENTRIES,
                        lambda: cities.execute_on_entries(Processor("REMOVE"), "*"),
                    ),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(capability, refused.exception.capability)
            # An older server refuses the consistency header first.
            older = {"X-Legio-Protocol": "nuntius/1"}
            newer = {**older, "X-Legio-Capabilities": MAP_REMOVE_ALL_PREDICATE}
            self.server.replies = [(400, b"", {}), (200, b"", older)]
            with self.assertRaises(UnsupportedCapability):
                cities.remove_all(where="*")
            self.server.replies = [(400, b"", {}), (200, b"", newer)]
            with self.assertRaises(LegioError):
                cities.remove_all(where="this =")
        paths = [(method, path) for method, path, _, _ in self.server.requests[:2]]
        self.assertEqual(
            [("POST", "/map-ops/cities/removeAllWhere"), ("POST", "/map-ops/cities/executeOnEntries")], paths
        )
        self.assertEqual("this = 'é'".encode(), self.server.requests[0][3])

    def test_an_older_server_refuses_what_concerns_the_database(self):
        with Nuntius(self.url) as client:
            cities = client.map("cities")
            for status in (404, 405):
                self.server.reply = status, b"", {}
                for capability, call in (
                    (MAP_EVICT, lambda: cities.evict("FR")),
                    (MAP_EVICT, cities.evict_all),
                    (MAP_PUT_TRANSIENT, lambda: cities.put_transient("FR", "Paris")),
                    (MAP_FLUSH, cities.flush),
                    (MAP_LOAD_KEYS, lambda: cities.load_all(["FR"], False)),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(capability, refused.exception.capability)

    def test_what_concerns_the_database_has_its_own_routes(self):
        with Nuntius(self.url) as client:
            cities = client.map("cities")
            self.server.reply = 200, b"true\n", {}
            self.assertTrue(cities.evict("a/b"))
            self.server.reply = 200, b"", {}
            cities.evict_all()
            cities.put_transient("FR", "Paris")
            cities.put_transient("FR", "Paris", 0)
            cities.flush()
            self.server.reply = 200, b"2\n", {}
            self.assertEqual(2, cities.load_all(["FR", "IT"], True))
            sent = len(self.server.requests)
            for refused in (["FR", "FR"], range(65)):
                with self.assertRaises((ValueError, TypeError)):
                    cities.load_all(refused, True)
            with self.assertRaises(TypeError):
                cities.load_all(["FR"], 1)
            with self.assertRaises(ValueError):
                cities.put_transient("FR", "Paris", -1)
            self.assertEqual(sent, len(self.server.requests))
        self.assertEqual(
            [
                ("DELETE", "/map-ops/cities/evict/a%2Fb", None),
                ("DELETE", "/map-ops/cities/evictAll", None),
                ("PUT", "/map-ops/cities/putTransient/FR", None),
                ("PUT", "/map-ops/cities/putTransient/FR", "0"),
                ("POST", "/map-ops/cities/flush", None),
                ("POST", "/map-ops/cities/loadKeys?replace=true", None),
            ],
            [(m, path, h.get("X-Legio-Ttl-Millis")) for m, path, h, _ in self.server.requests],
        )

    def test_an_idle_limit_keeps_absent_and_empty_apart(self):
        with Nuntius(self.url) as client:
            cities = client.map("cities")
            self.server.reply = 201, b"", {}
            self.assertIsNone(cities.put("FR", "Paris", 0, 500))
            self.server.reply = 200, b"\n", {}
            self.assertEqual("", cities.put("FR", "Paris", 0, 500))
            self.server.reply = 201, b"", {}
            with self.assertRaises(LegioError):
                client.map("cities", "ALL").put("FR", "Paris", 0, 500)
            with self.assertRaises(LegioError):
                cities.set_ttl("FR", 0)
        sent = [(h["X-Legio-Ttl-Millis"], h.get("X-Legio-Max-Idle-Millis")) for _, _, h, _ in self.server.requests]
        self.assertEqual([("0", "500")] * 3 + [("0", None)], sent)

    def test_multimap_keeps_distinct_values_in_order(self):
        with Nuntius(self.url) as client:
            orders = client.multi_map("orders", keys=INTEGER, values=LONG)
            self.assertEqual("orders", orders.name())
            self.server.replies = [(200, b"true\n", {}), (200, b"false\n", {})]
            self.assertTrue(orders.add(-7, 42))
            self.assertFalse(orders.remove(-7, 42))
            self.server.replies = [(200, b"+NDI.+LTE\n", {}), (200, b"\n", {}), (200, b"2\n", {})]
            self.assertEqual([42, -1], orders.values(-7))
            self.assertEqual([], orders.remove_all(-7))
            self.assertEqual(2, orders.count(-7))
            self.server.reply = 200, b"+KzU\n", {}
            with self.assertRaises(ValueError):
                orders.values(-7)
            self.server.reply = 409, b"full", {}
            with self.assertRaises(LegioError) as full:
                orders.add(-7, 1)
            self.assertEqual(409, full.exception.status)
            before = len(self.server.requests)
            for name in ("", " ", "__legio.files"):
                with self.assertRaises(ValueError):
                    client.multi_map(name)
            with self.assertRaises(TypeError):
                client.multi_map("orders").add("k", None)
            self.assertEqual(before, len(self.server.requests))
        base = "/structures/multimap/orders/"
        self.assertEqual(
            [
                ("POST", base + "add/-7", b"42"),
                ("POST", base + "remove/-7", b"42"),
                ("GET", base + "values/-7?format=fields", b""),
                ("POST", base + "removeAll/-7?format=fields", b""),
                ("GET", base + "count/-7", b""),
            ],
            [(method, path, body) for method, path, _, body in self.server.requests[:5]],
        )

    def test_a_multimap_needs_a_server_that_offers_it(self):
        with Nuntius(self.url) as client:
            orders = client.multi_map("orders")
            for status in (404, 405):
                self.server.reply = status, b"Unknown structure", {}
                for call in (
                    lambda: orders.add("k", "v"),
                    lambda: orders.remove("k", "v"),
                    lambda: orders.values("k"),
                    lambda: orders.count("k"),
                    lambda: orders.remove_all("k"),
                ):
                    with self.assertRaises(UnsupportedCapability) as refused:
                        call()
                    self.assertEqual(MULTIMAP, refused.exception.capability)
        older = 200, b"", {"X-Legio-Protocol": "nuntius/1"}
        self.server.requests.clear()
        with Nuntius([self.url]) as client:
            self.server.reply = older
            with self.assertRaises(UnsupportedCapability):
                client.multi_map("orders").add("k", "v")
        self.assertEqual(["/health/ready"], [path for _, path, _, _ in self.server.requests])

    def test_an_atomic_reference_tells_none_from_empty(self):
        with Nuntius(self.url, token="secret") as client:
            reference = client.atomic_reference("été/r", INTEGER)
            self.server.reply = 200, b"~\n", {}
            self.assertIsNone(reference.get())
            self.assertIsNone(client.atomic_reference("r").get_and_set(""))
            self.server.reply = 200, b"+Nw\n", {}
            self.assertEqual(7, reference.get_and_set(None))
            self.server.reply = 200, b"+ZmFsc2U\n", {}
            self.assertFalse(reference.compare_and_set(None, -3))
            self.server.reply = 200, b"", {}
            self.assertIsNone(reference.set(8))
            for value in ("é" * 32768 + "a", "\ud800"):
                with self.assertRaises(ValueError):
                    client.atomic_reference("r").set(value)
            for name in ("", " ", "__legio.x", "a\nb"):
                with self.assertRaises(ValueError):
                    client.atomic_reference(name)
        name = b"+w6l0w6kvcg"
        self.assertEqual(
            [
                ("/portable/reference/get", name),
                ("/portable/reference/get-and-set", b"+cg.+"),
                ("/portable/reference/get-and-set", name + b".~"),
                ("/portable/reference/compare-and-set", name + b".~.+LTM"),
                ("/portable/reference/set", name + b".+OA"),
            ],
            [(path, body) for _, path, _, body in self.server.requests],
        )

    def test_an_atomic_reference_is_never_sent_twice_and_needs_the_capability(self):
        with Nuntius(self.url) as client:
            reference = client.atomic_reference("r")
            self.server.reply = 404, b"", {}
            with self.assertRaises(UnsupportedCapability) as refused:
                reference.set("x")
            self.assertEqual(ATOMIC_REFERENCE, refused.exception.capability)
            self.server.reply = 503, b'{"error":"nothing_changed"}', {}
            with self.assertRaises(LegioError) as certain:
                reference.compare_and_set("x", "y")
            self.assertEqual("nothing_changed", certain.exception.code)
        self.assertEqual(2, len(self.server.requests))
        self.server.requests.clear()
        with Nuntius([self.url]) as client:
            self.server.reply = 200, b"", {"X-Legio-Protocol": "nuntius/1"}
            with self.assertRaises(UnsupportedCapability):
                client.atomic_reference("r").get()
        self.assertEqual(["/health/ready"], [path for _, path, _, _ in self.server.requests])

    def test_a_count_down_latch_opens_rounds_and_waits(self):
        with Nuntius(self.url, token="secret") as client:
            latch = client.count_down_latch("été/r")
            self.server.reply = 200, b"+dHJ1ZQ\n", {}
            self.assertTrue(latch.try_set_count(2**31 - 1))
            self.server.reply = 200, b"", {}
            self.assertIsNone(latch.count_down())
            self.server.reply = 200, b"+Nw\n", {}
            self.assertEqual(7, latch.get_count())
            self.server.reply = 200, b"+ZmFsc2U\n", {}
            self.assertFalse(latch.wait(250))
            for count in (0, -1, 2**31):
                with self.assertRaises(ValueError):
                    latch.try_set_count(count)
            for millis in (-1, 300_001):
                with self.assertRaises(ValueError):
                    latch.wait(millis)
            for name in ("", " ", "__legio.x", "a\nb"):
                with self.assertRaises(ValueError):
                    client.count_down_latch(name)
        name = b"+w6l0w6kvcg"
        self.assertEqual(
            [
                ("/portable/latch/try-set-count", name + b".+MjE0NzQ4MzY0Nw"),
                ("/portable/latch/count-down", name),
                ("/portable/latch/get-count", name),
                ("/portable/latch/await", name + b".+MjUw"),
            ],
            [(path, body) for _, path, _, body in self.server.requests],
        )

    def test_the_longest_wait_ends_before_its_request(self):
        with Nuntius(self.url, timeout=5) as client:
            with patch.object(client, "_request", return_value="+ZmFsc2U") as request:
                self.assertFalse(client.count_down_latch("l").wait(300_000))
        self.assertGreaterEqual(request.call_args.kwargs["timeout"], 330)

    def test_a_count_down_is_never_sent_twice_and_needs_the_capability(self):
        with Nuntius(self.url) as client:
            latch = client.count_down_latch("l")
            self.server.reply = 404, b"", {}
            with self.assertRaises(UnsupportedCapability) as refused:
                latch.count_down()
            self.assertEqual(COUNT_DOWN_LATCH, refused.exception.capability)
            self.server.reply = 503, b'{"error":"nothing_changed"}', {}
            with self.assertRaises(LegioError) as certain:
                latch.count_down()
            self.assertEqual("nothing_changed", certain.exception.code)
        self.assertEqual(2, len(self.server.requests))
        self.server.requests.clear()
        with Nuntius([self.url]) as client:
            self.server.reply = 200, b"", {"X-Legio-Protocol": "nuntius/1"}
            with self.assertRaises(UnsupportedCapability):
                client.count_down_latch("l").wait(0)
        self.assertEqual(["/health/ready"], [path for _, path, _, _ in self.server.requests])

    def test_objects_are_listed_measured_and_destroyed_by_their_exact_name(self):
        from legio_client.compute import _record

        def lines(*records):
            return "\n".join(_record(*r) for r in records).encode() + b"\n"

        with Nuntius(self.url, token="secret") as client:
            objects = client.objects()
            self.server.reply = 200, lines(("false",), ("map", "été"), ("queue", "a*")), {}
            self.assertEqual(Inventory(False, [Ref("map", "été"), Ref("queue", "a*")]), objects.list())
            self.server.reply = 200, lines(("true",)), {}
            self.assertEqual(Inventory(True, []), objects.list("queue"))
            self.server.reply = (
                200,
                lines(
                    ("map", "été", "node", "7"),
                    ("cluster", "entries", "3"),
                    ("local", "entries", "1"),
                    ("later", "entries", "9"),
                ),
                {},
            )
            self.assertEqual(
                Statistics(Ref("map", "été"), Target("node", 7), {"entries": 3}, {"entries": 1}),
                objects.statistics("map", "été"),
            )
            self.server.reply = 200, lines(("true",)), {}
            self.assertTrue(objects.destroy("queue", "a*"))
            self.server.reply = 409, b'{"error":"held"}', {}
            with self.assertRaises(LegioError) as held:
                objects.destroy("lock", "l")
            self.assertEqual(409, held.exception.status)
            self.server.reply = 404, b"", {}
            with self.assertRaises(UnsupportedCapability) as refused:
                objects.destroy("queue", "q")
            self.assertEqual(OBJECTS, refused.exception.capability)
        self.assertEqual(
            [
                ("/portable/object/list", b"~"),
                ("/portable/object/list", lines(("queue",)).strip()),
                ("/portable/object/statistics", lines(("map", "été")).strip()),
                ("/portable/object/destroy", lines(("queue", "a*")).strip()),
                ("/portable/object/destroy", lines(("lock", "l")).strip()),
                ("/portable/object/destroy", lines(("queue", "q")).strip()),
            ],
            [(path, body) for _, path, _, body in self.server.requests],
        )

    def test_pool_picks_a_server_that_offers_the_capability(self):
        older = 200, b"", {"X-Legio-Protocol": "nuntius/1"}
        newer = 200, b"", {**older[2], "X-Legio-Capabilities": MAP_PUT_IF_ABSENT_TTL}
        urls = [self.url, self.url.replace("127.0.0.1", "localhost")]
        with Nuntius(urls) as client:
            cities = client.map("cities")
            self.server.replies = [older, newer, (200, b"true\n", {})]
            self.assertTrue(cities.put_if_absent("FR", "Paris", 1000))
            self.server.replies = [older, older]
            with self.assertRaises(UnsupportedCapability):
                cities.put_if_absent("FR", "Paris", 1000)
        writes = [headers for method, _, headers, _ in self.server.requests if method == "PUT"]
        self.assertEqual(["1000"], [headers["X-Legio-Ttl-Millis"] for headers in writes])

    def test_a_map_listener_decodes_changes_and_reports_losses(self):
        from legio_client.compute import _record

        def frame(*fields):
            return b"data: " + _record(*fields).encode() + b"\n\n"

        stream = {"Content-Type": "text/event-stream"}
        self.server.replies = [
            (429, b"", {}),
            (
                200,
                b"".join(
                    [
                        frame(0, "ADDED", "7", None, "8", -1, 0),
                        frame(0, "UPDATED", "seven", "8", "9", -1, 0),
                        frame(0, "LOST", None, None, None, 5, 3),
                        frame(0, "EXPIRED", "7", "8", None, -1, 0),
                    ]
                ),
                stream,
            ),
            (429, b"", {}),
            (200, frame(0, "REMOVED", "7", None, None, -1, 0), stream),
            (403, b"", {}),
        ]
        seen, ended = [], Event()

        def on_event(event):
            seen.append(event)
            raise ValueError("A failing callback does not stop the events")

        with Nuntius(self.url) as client, self.assertLogs("legio_client", "ERROR"):
            stock = client.map("stock", keys=INTEGER, values=LONG)
            with stock.add_entry_listener(
                on_event,
                7,
                include_value=False,
                on_lost=lambda partition, count: seen.append((partition, count)),
                on_end=lambda error: (seen.append(error.status), ended.set()),
            ):
                self.assertTrue(ended.wait(10))
        self.assertEqual(
            [
                MapEvent("ADDED", 7, None, 8),
                (-1, 1),
                (5, 3),
                MapEvent("EXPIRED", 7, 8, None),
                MapEvent("REMOVED", 7, None, None),
                403,
            ],
            seen,
        )
        self.assertEqual(
            {"/events/entries/stock?format=fields&values=false&key=7"},
            {request[1] for request in self.server.requests},
        )

    def test_a_map_listener_refuses_a_bad_filter_and_an_older_server(self):
        with Nuntius(self.url) as client:
            cities = client.map("cities")
            for bad in ({"key": "FR", "where": "*"}, {"where": " "}, {"where": "a" * 4097}):
                with self.assertRaises(ValueError):
                    cities.add_entry_listener(print, **bad)
            self.assertEqual([], self.server.requests)
            for status in (404, 405):
                self.server.reply = status, b"", {}
                with self.assertRaises(UnsupportedCapability) as refused:
                    cities.add_entry_listener(print, where="this = 'é'")
                self.assertEqual(MAP_ENTRY_LISTENER, refused.exception.capability)
        self.assertEqual(
            "/events/entries/cities?format=fields&values=true&where=this%20%3D%20%27%C3%A9%27",
            self.server.requests[-1][1],
        )

    def test_the_other_listeners_have_their_own_routes(self):
        from legio_client.compute import _record

        def frame(*fields):
            return b"data: " + _record(*fields).encode() + b"\n\n"

        stream = {"Content-Type": "text/event-stream"}
        items = b"".join(
            [
                frame(0, "ADDED", None, None, "8", -1, 0),
                frame(0, "ADDED", None, None, "eight", -1, 0),
                frame(0, "REMOVED", None, "8", None, -1, 0),
                frame(0, "LOST", None, None, None, -1, -1),
            ]
        )
        with Nuntius(self.url) as client:
            for add, path, extra in (
                (
                    client.queue("jobs", 4, codec=INTEGER).add_item_listener,
                    "/events/queues/jobs?format=fields&values=true",
                    QUEUE_ITEM_LISTENER,
                ),
                (
                    client.crdt_set("jobs", INTEGER).add_item_listener,
                    "/events/sets/jobs?format=fields&values=true",
                    SET_ITEM_LISTENER,
                ),
                (
                    client.replicated_map("jobs").add_entry_listener,
                    "/events/replicated/jobs?format=fields&values=true",
                    REPLICATED_ENTRY_LISTENER,
                ),
            ):
                with self.subTest(path):
                    self.server.requests.clear()
                    self.server.reply = 404, b"", {}
                    with self.assertRaises(UnsupportedCapability) as refused:
                        add(print)
                    self.assertEqual(extra, refused.exception.capability)
                    self.assertEqual({path}, {request[1] for request in self.server.requests})
                    if extra == REPLICATED_ENTRY_LISTENER:
                        continue
                    self.server.replies = [(200, items, stream), (403, b"", {})]
                    seen, ended = [], Event()
                    with add(
                        seen.append,
                        on_lost=seen.append,
                        on_end=lambda error, seen=seen, ended=ended: (
                            seen.append(error.status),
                            ended.set(),
                        ),
                    ):
                        self.assertTrue(ended.wait(10))
                    self.assertEqual(
                        [ItemEvent("ADDED", 8), 1, ItemEvent("REMOVED", 8), -1, 403], seen
                    )

    def test_a_map_listener_reconnects_to_a_server_that_offers_it(self):
        older = 200, b"", {"X-Legio-Protocol": "nuntius/1"}
        newer = 200, b"", {**older[2], "X-Legio-Capabilities": MAP_ENTRY_LISTENER}
        stream = 200, b": ready\n\n", {"Content-Type": "text/event-stream"}
        urls = [self.url, self.url.replace("127.0.0.1", "localhost")]
        denied = 401, b"", {}
        self.server.replies = [older, newer, stream, older, older, newer, stream, newer, denied]
        ended = Event()
        with (
            Nuntius(urls) as client,
            client.map("cities").add_entry_listener(print, on_end=lambda error: ended.set()),
        ):
            self.assertTrue(ended.wait(10))
        self.assertEqual(3, sum("/events/" in request[1] for request in self.server.requests))

    def test_a_follower_decodes_its_calls_and_doubts_all_when_the_stream_breaks(self):
        from legio_client.compute import _record

        def frame(*fields):
            return b"data: " + _record(*fields).encode() + b"\n\n"

        stream = {"Content-Type": "text/event-stream"}
        self.server.replies = [
            (429, b"", {}),
            (
                200,
                b"".join(
                    [
                        b": ready\n\n",
                        frame("ENTRY", 4, "7", "8"),
                        frame("LOADED", 4, 0),
                        frame("ENTRY", 5, "seven", "8"),
                        frame("ENTRY", 4, "7", "eight"),
                        frame("REMOVED", 5, "seven"),
                        frame("REMOVED", 4, "7"),
                        frame("UNREADABLE", 6),
                        frame("STALE", 4),
                    ]
                ),
                stream,
            ),
            (429, b"", {}),
            (200, frame("ENTRY", 4, "7", "9"), stream),
            (403, b"", {}),
        ]
        seen, ended = [], Event()

        def call(name):
            return lambda *values: seen.append((name, *values))

        with Nuntius(self.url) as client:
            stock = client.map("stock", keys=INTEGER, values=LONG)
            with stock.follow(
                "this > 1",
                on_entry=call("entry"),
                on_removed=call("removed"),
                on_stale=call("stale"),
                on_loaded=call("loaded"),
                on_unreadable=call("unreadable"),
                on_end=lambda error: (seen.append(error.status), ended.set()),
            ):
                self.assertTrue(ended.wait(10))
        self.assertEqual(
            [
                ("entry", 4, 7, 8),
                ("loaded", 4, 0),
                ("unreadable", 5),
                ("removed", 4, 7),
                ("unreadable", 4),
                ("removed", 4, 7),
                ("unreadable", 6),
                ("stale", 4),
                ("stale", -1),
                ("entry", 4, 7, 9),
                ("stale", -1),
                403,
            ],
            seen,
        )
        self.assertEqual(
            {"/events/follow/stock?format=fields&where=this%20%3E%201"},
            {request[1] for request in self.server.requests},
        )

    def test_a_follower_refuses_a_bad_predicate_line_or_server(self):
        from legio_client.compute import _record

        stream = {"Content-Type": "text/event-stream"}
        ended = Event()
        calls = dict.fromkeys(("on_entry", "on_removed", "on_stale", "on_loaded"), print)
        with Nuntius(self.url) as client:
            cities = client.map("cities")
            for bad in (" ", "", "a" * 4097):
                with self.assertRaises(ValueError):
                    cities.follow(bad, **calls)
            self.assertEqual([], self.server.requests)
            for status in (404, 405):
                self.server.reply = status, b"", {}
                with self.assertRaises(UnsupportedCapability) as refused:
                    cities.follow("*", **calls)
                self.assertEqual(MAP_FOLLOW, refused.exception.capability)
            self.server.reply = 200, b"data: " + _record("LATER", 1).encode() + b"\n\n", stream
            with cities.follow("*", **calls, on_end=lambda error: ended.set()):
                self.assertTrue(ended.wait(10))

    def test_pool_rejects_bad_origins_and_rechecks_after_failure(self):
        for urls in ([], [self.url, "https://host"], ["http://u:p@host"], ["http://host/maps"]):
            with self.assertRaises(ValueError):
                Nuntius(urls)
        self.server.replies = [
            (200, b"", {}),
            (200, b"", {"X-Legio-Protocol": "nuntius/2"}),
            (503, b"", {}),
            (403, b"", {}),
            (200, b"", {"X-Legio-Protocol": "nuntius/1"}),
            (201, b"", {}),
        ]
        with Nuntius([self.url]) as client:
            cities = client.map("cities")
            for message in ("Incompatible", "Incompatible", "No ready"):
                with self.assertRaisesRegex(ConnectionError, message):
                    cities.put("FR", "Paris")
            with self.assertRaises(LegioError):
                cities.get("FR")
            self.assertIsNone(cities.put("FR", "Paris"))
        self.assertEqual(1, sum(r[0] == "PUT" for r in self.server.requests))
