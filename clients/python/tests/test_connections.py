"""Connections kept open between calls, over loopback HTTP/1.1 servers without a cluster."""

import copy
import gc
import multiprocessing
import os
import pickle
import socket
import unittest
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from http.client import RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Barrier, Event, Lock, Thread
from unittest import mock

from legio_client import Legio, LegioError, Nuntius
from legio_client._http import _Idle
from legio_client.compute import _record


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def respond(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        server = self.server
        with server.lock:
            server.requests.append((self.client_address[1], self.command, self.path))
            drop = len(server.requests) in server.drop
        if drop:  # applied, but the answer is lost
            self.close_connection = True
            return
        if self.path.startswith("/events/"):
            self.stream()
            return
        if server.barrier:
            server.barrier.wait(5)
        status, content = server.answer(self.command, self.path, body)
        self.send_response(status)
        self.send_header("X-Legio-Protocol", "nuntius/1")
        if status != 204:
            self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)
        if server.hang_up:
            self.close_connection = True

    do_GET = do_PUT = do_POST = do_DELETE = respond

    def stream(self):
        """The same event again and again, until the client leaves."""
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        frame = b"data: " + _record(0, "ADDED", "FR", None, "Paris", -1, 0).encode() + b"\n\n"
        self.close_connection = True
        with suppress(OSError):
            while not self.server.released.wait(0.02):
                self.wfile.write(b"%x\r\n%s\r\n" % (len(frame), frame))

    def finish(self):
        super().finish()
        with suppress(OSError):  # the client left first
            self.connection.shutdown(socket.SHUT_RDWR)
        self.server.closed.set()

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64  # the default, 5, drops some of the connections opened together

    def handle_error(self, request, client_address):
        pass  # a client that leaves early is part of the tests


def answer(method, path, body):
    if path == "/health/ready":
        return 200, b"READY\n"
    if "/poll" in path:
        return 204, b""
    if "missing" in path:
        return 404, b'{"error":"not_found"}'
    if method == "PUT":
        return 201, b""
    return 200, path.rsplit("/", 1)[1].encode()


def read_in_child(client, results):
    results.put((client.get("cities", "child"), os.getpid()))


class ConnectionTest(unittest.TestCase):
    def setUp(self):
        self.server = server = Server(("127.0.0.1", 0), Handler)
        server.lock, server.closed = Lock(), Event()
        server.requests, server.drop, server.barrier = [], set(), None
        server.answer, server.hang_up = answer, False
        server.released = Event()
        self.addCleanup(server.released.set)
        thread = Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}"

    def connections(self):
        return len({port for port, _, _ in self.server.requests})

    def test_calls_share_one_connection_whatever_the_answer(self):
        with Nuntius(self.url, timeout=5) as client:
            cities = client.map("cities")
            self.assertIsNone(cities.put("FR", "Paris"))
            self.assertEqual("FR", cities.get("FR"))
            self.assertIsNone(cities.get("missing"))
            self.assertIsNone(client.queue("jobs").poll())
            with self.assertRaises(LegioError):
                client.counter("missing").get()
            client.capabilities()
        self.assertEqual((6, 1), (len(self.server.requests), self.connections()))

    def test_the_probe_and_the_call_share_one_connection(self):
        with Nuntius([self.url], timeout=5) as client:
            for _ in range(3):
                client.map("cities").get("FR")
        self.assertEqual((6, 1), (len(self.server.requests), self.connections()))

    def test_a_write_leaves_on_a_new_connection_when_the_server_closed_the_kept_one(self):
        self.server.hang_up = True
        with Legio(self.url, timeout=5) as client:
            for _ in range(3):
                self.server.closed.clear()
                self.assertIsNone(client.put("cities", "FR", "Paris"))
                self.assertTrue(self.server.closed.wait(5))
        self.assertEqual((3, 3), (len(self.server.requests), self.connections()))

    def test_a_connection_left_idle_is_replaced(self):
        with Legio(self.url, timeout=5) as client:
            client.get("cities", "FR")
            with mock.patch.object(_Idle, "SECONDS", 0):
                client.get("cities", "FR")
        self.assertEqual(2, self.connections())

    def test_a_lost_answer_repeats_a_read_once_and_never_a_write(self):
        with Legio(self.url, timeout=5) as client:
            client.get("cities", "FR")
            self.server.drop = {2}
            self.assertEqual("FR", client.get("cities", "FR"))
            self.assertEqual((3, 2), (len(self.server.requests), self.connections()))
            self.server.drop = {4, 5}
            with self.assertRaises(RemoteDisconnected):
                client.get("cities", "FR")
            self.assertEqual(5, len(self.server.requests))
            for write in (
                lambda: client.put("cities", "FR", "Paris"),
                lambda: client.remove("cities", "FR"),
            ):
                client.get("cities", "FR")
                before = len(self.server.requests)
                self.server.drop = {before + 1}
                with self.assertRaises(RemoteDisconnected):
                    write()
                self.assertEqual(before + 1, len(self.server.requests))

    def test_a_partly_read_answer_is_not_mixed_with_the_next_one(self):
        with Legio(self.url, timeout=5) as client:
            with client._open("GET", "/v1/maps/cities/entries/Marseille") as response:
                self.assertEqual(b"Mar", response.read(3))
            self.assertEqual("FR", client.get("cities", "FR"))
        self.assertEqual(2, self.connections())

    def test_each_call_applies_its_own_timeout(self):
        with Legio(self.url, timeout=5) as client:
            client.get("cities", "FR")
            with client._open("GET", "/v1/maps/cities/entries/FR", timeout=0.2) as response:
                response.read()
            release = Event()
            self.addCleanup(release.set)

            def slow(*_):
                release.wait(1)  # well before the 5 s of the client
                return 200, b""

            self.server.answer = slow
            with self.assertRaises(TimeoutError), client._open("GET", "/slow", timeout=0.2):
                pass
        self.assertEqual((3, 1), (len(self.server.requests), self.connections()))

    def test_threads_never_share_a_connection_at_the_same_time(self):
        threads = _Idle.PER_SERVER + 4
        with Legio(self.url, timeout=5) as client, ThreadPoolExecutor(threads) as pool:
            self.server.barrier = Barrier(threads)
            keys = [f"k{i}" for i in range(threads)]
            self.assertEqual(keys, list(pool.map(lambda key: client.get("cities", key), keys)))
            self.assertEqual(threads, self.connections())
            self.server.barrier = None
            kept = sum(map(len, client._idle._stacks.values()))
            self.assertEqual(_Idle.PER_SERVER, kept)
            keys = [f"k{i}" for i in range(500)]
            self.assertEqual(keys, list(pool.map(lambda key: client.get("cities", key), keys)))

    def test_closing_or_dropping_the_client_closes_its_connections(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error", ResourceWarning)
            client = Legio(self.url, timeout=5)
            client.get("cities", "FR")
            client.close()
            self.assertTrue(self.server.closed.wait(5))
            with self.assertRaises(RuntimeError):
                client.get("cities", "FR")
            self.server.closed.clear()
            client = Legio(self.url, timeout=5)
            client.get("cities", "FR")
            del client
            gc.collect()
            self.assertTrue(self.server.closed.wait(5))

    def test_a_listener_has_its_own_connection_and_closing_it_leaves_the_others(self):
        with Nuntius(self.url, timeout=5) as client:
            cities = client.map("cities")
            cities.get("FR")
            first, second = Event(), Event()
            one = cities.add_entry_listener(lambda event: first.set(), "FR")
            with cities.add_entry_listener(lambda event: second.set(), where="this = 'Paris'"):
                self.assertTrue(first.wait(5) and second.wait(5))
                self.assertEqual("FR", cities.get("FR"))
                self.server.closed.clear()
                one.close()
                self.assertTrue(self.server.closed.wait(5))
                second.clear()
                self.assertTrue(second.wait(5))
                for _ in range(3):
                    self.assertEqual("FR", cities.get("FR"))
        streams = [
            i for i, request in enumerate(self.server.requests) if request[2].startswith("/events/")
        ]
        self.assertEqual(2, len(streams))
        for i in streams:
            port = self.server.requests[i][0]
            self.assertNotIn(port, [request[0] for request in self.server.requests[i + 1 :]])
        self.assertEqual(3, self.connections())

    def test_a_copy_opens_its_own_connection(self):
        with Legio(self.url, timeout=5) as client:
            client.get("cities", "FR")
            for other in (pickle.loads(pickle.dumps(client)), copy.deepcopy(client)):
                with other:
                    self.assertEqual("FR", other.get("cities", "FR"))
            client.get("cities", "FR")
        self.assertEqual(3, self.connections())

    @unittest.skipUnless("fork" in multiprocessing.get_all_start_methods(), "needs fork")
    def test_a_forked_process_opens_its_own_connection(self):
        context = multiprocessing.get_context("fork")
        with Legio(self.url, timeout=5) as client, warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # forking with threads
            client.get("cities", "FR")
            results = context.SimpleQueue()
            child = context.Process(target=read_in_child, args=(client, results))
            child.start()
            child.join(10)
            self.assertEqual(0, child.exitcode)
            value, pid = results.get()
            self.assertEqual("child", value)
            self.assertNotEqual(os.getpid(), pid)
            self.assertEqual("parent", client.get("cities", "parent"))
        ports = [port for port, _, _ in self.server.requests]
        self.assertEqual(ports[0], ports[2])
        self.assertNotEqual(ports[0], ports[1])


if __name__ == "__main__":
    unittest.main()
