"""Compare the installed Python package with compiled Nuntius on a loopback HTTP fixture."""

import base64
import dataclasses
import os
import re
import subprocess
import tempfile
from concurrent.futures import Future
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread

from legio_client import (
    INTEGER,
    TEXT,
    Destination,
    DurableRequest,
    LegioError,
    MapPage,
    MapView,
    Nuntius,
    Pipeline,
    Processor,
    Query,
    ReplicatedMap,
    Schedule,
    SessionMap,
    Target,
    Task,
    Update,
)
from legio_client.services import CounterSession


def fields(*values):
    return b".".join(
        b"~" if value is None else b"+" + base64.urlsafe_b64encode(str(value).encode()).rstrip(b"=")
        for value in values
    )


def service_reply(path):
    stamp = "2026-01-02T03:04:05Z"
    target = fields("uuid", 7).decode()
    if path.startswith("/cluster/observe/"):
        if "/jvm?" in path:
            return fields("uuid", 7, 1, "21", 2, 3, 4, 5, 6, 7, 8, 9)
        if path.endswith("/persistence"):
            return fields(target, "READY", "", fields(1, 2).decode(), "", None)
        if path.endswith("/maintenance"):
            return fields(target, "RUNNING", 1, 2, 3, 4, "")
        member = fields(target, "localhost", "false", "true", "ALIVE", 1, 2, None).decode()
        return fields("local", "1", "ACTIVE", "true", "false", "true", 27, 1, 0, 0, member)
    if "/maintenance?" in path:
        return (
            fields(target, 123, "", "")
            if "value=preview" in path
            else fields(target, "RUNNING", 1, 2, 3, 4, "")
        )
    if "/persistence/" in path:
        return fields("test", stamp, 3, fields("a", "b").decode(), 10, 20, "PT2S", "/backups/test")
    if path.startswith("/api/maps?details=stats"):
        health = fields(target, "true", *range(13)).decode()
        return fields("false", fields("été", health).decode())
    if path.startswith(("/map-ops/", "/replicated/")) and ("/keys?" in path or "/list?" in path):
        keys = "/keys?" in path
        return fields(
            None,
            1,
            15,
            "true",
            "KEYS" if keys else "ENTRIES",
            fields("a", None if keys else "é").decode(),
        )
    if path.startswith("/compute/deploy?"):
        return b"true"
    if path.startswith("/batches/code?"):
        return fields("a" * 64)
    if path.startswith("/batches/freeze?"):
        return fields("positions/v1", "positions", 3, "b" * 64)
    if path.startswith("/batches/submit?"):
        return fields("id", "a" * 64, stamp, "true")
    if path.startswith("/structures/list/"):
        return fields("7.1f", "é", "")
    if path.startswith("/structures/ringbuffer/"):
        return fields(9, 10, 2) if "/bounds?" in path else fields(11, 9, "é", 10, "")
    if path.startswith("/structures/set/typed/list?"):
        return fields("-7", "42")
    if "/stats?" in path:
        return fields(target, "true", *range(13))
    if "/route?" in path:
        return fields(target, 19, "node")
    if "/indexes?" in path:
        return fields("city", "HASH")
    if "/stat?" in path:
        return fields("false", 12, stamp)
    if "/directory?" in path:
        return fields("value", "false", 12, stamp)
    if "/cat?" in path:
        return fields("é", "false")
    if "/load?" in path:
        return b"42"
    return fields("é", "")


def portable_reply(path):
    def nested(*values):
        return fields(*values).decode()

    op = path.split("/")[-1]
    if path.startswith("/portable/task/"):
        job = nested("job", "JOB", None, "SUCCEEDED", "uuid", 1, 2, 2, 3, None)
        replies = {"status": fields(job), "read": fields("été", None, 0), "take": fields(None, "report", 42)}
        if op in replies:
            return replies[op]
        if op in ("cancel", "release"):
            return fields("true")
        op = "submit-detached"
    if path == "/portable/object/list":
        return fields("false") + b"\n" + fields("cp-map", "é\nà") + b"\n" + fields("queue", "")
    if path == "/portable/object/statistics":
        measures = (("cluster", "size", 3), ("local", "hits", 7), ("later", "x", 1), ("cluster", "bytes", 9))
        return b"\n".join([fields("map", "é", "uuid", 7), *(fields(*m) for m in measures)])
    if op == "open":
        return fields("1a688fb0-772c-4799-a0db-ba3e04871741")
    if op in ("renew", "close", "cancel-stream", "unlock", "release", "set", "count-down"):
        return b""
    if op == "query":
        return fields(nested("city"), nested(nested("TEXT", "Paris")), None)
    if op == "describe":
        return fields(nested("clé", "é", 3, 2, "false", None), "next")
    if op.startswith("execute-on-"):
        return fields("key", None)
    if op == "applications":
        return fields("tool", 3, 42, "2026-01-02T03:04:05Z")
    if op == "execute":
        return fields("uuid", "42")
    if op == "result":
        return fields(None, "report", 42)
    if op == "submit-detached":
        return fields("id", "a" * 64, "2026-01-02T03:04:05Z", "false")
    if op in ("batch", "batch-control"):
        return fields("PAUSED", "v2", 5, 8, nested("worker PAUSE"))
    if op == "add":
        return fields("true")
    if op == "runs":
        ended = fields(3, 1000, 1200, 1300, "uuid", "42", "false", None)
        return ended + b"\n" + fields(4, 2000, 0, 2500, "uuid", None, "true", "é")
    if op == "durable-progress":
        protection = nested(2, 1, 3, nested("node-c"), 2)
        counts = (2, 5, 1005, 600, 180, 12, 436, 0, 1767225600000)
        return fields(nested("id", "RUNNING", "node-b", *counts, "report", protection))
    if op == "batch-page":
        return fields(5, "10", None, None) + b"\n" + fields(6, None, "Error", "six")
    if op in ("jobs", "job"):
        job = fields("job", "JOB", None, "SUCCEEDED", "uuid", 1, 2, 2, 3, None)
        return fields(job.decode()) if op == "job" else job
    if op == "count":
        return fields("id", 42)
    if op in ("datasets", "dataset"):
        progress = fields("id", "action", "SUCCEEDED", 4, 4, None)
        return fields(progress.decode()) if op == "dataset" else progress
    if op == "outcome":
        return fields(nested("SUCCEEDED", "42", None, None, None, "false"))
    if op in ("stream", "streams", "start-stream"):
        row = fields("id", "pipe", "RUNNING", None)
        return fields(row.decode()) if op == "stream" else row
    if op == "map-keys":
        return fields("a", "b")
    if op in ("map-remove", "map-put"):
        return fields(None)
    if op in (
        "try-lock",
        "get",
        "get-and-set",
        "map-get",
        "map-size",
        "start-dataset",
        "add-and-get",
        "get-and-add",
        "available-permits",
        "drain",
        "put-if-absent",
        "get-count",
    ):
        return fields(42)
    if op in ("increase", "reduce") or path.startswith("/portable/cp-map/"):
        return b""
    return fields("true")


class Fixture(BaseHTTPRequestHandler):
    def respond(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        fields = (
            "Authorization",
            "X-Legio-Consistency",
            "Last-Event-ID",
            "X-Legio-Ttl-Millis",
            "X-Legio-Max-Idle-Millis",
            "X-Legio-Session",
        )
        headers = tuple(self.headers.get(key) for key in fields)
        self.server.calls.append((self.command, self.path, headers, body))
        status, content = 200, b"42\n"
        extra = {}
        if headers[1]:
            extra["X-Legio-Consistency"] = headers[1]
        if self.path == "/health/ready":
            extra["X-Legio-Capabilities"] = (
                "map-entry-listener/1, map-put-if-absent-ttl/1, map-set-ttl/1, map-max-idle/1, map-remove-all-predicate/1, "
                "map-execute-on-entries/1, later/2, topic-publish-all/1, "
                "replicated-entry-listener/1, queue-item-listener/1, set-item-listener/1, "
                "map-evict/1, map-put-transient/1, map-flush/1, map-load-keys/1, map-follow/1, "
                "durable-tasks/1"
            )
        elif self.path.startswith("/portable/"):
            content = portable_reply(self.path) + b"\n"
        elif self.path.startswith("/structures/list/") and "/page?" in self.path:
            content = service_reply(self.path) + b"\n"
        elif self.path.endswith(("/getAll", "/removeAll")) or "/page?" in self.path:
            content = b"YQ:MQ\nYg:\n"
            if "/page?" in self.path:
                content = (b"next" if not body else b"") + b"\n" + content
        elif self.path.endswith("/putAll") or "/putTransient/" in self.path:
            content = b""
        elif self.path.startswith("/v1/maps/"):
            content = b"Paris\n\n"
            if self.path.endswith("/missing"):
                status, content = 404, b'{"error":"not_found"}'
            elif self.path.endswith("/created"):
                status, content = 201, b""
            elif self.path.endswith("/empty"):
                content = b""
            elif self.path.endswith("/denied"):
                status, content = 403, b'{"error":"Forbidden"}'
            elif self.path.endswith("/typed"):
                status, content = 409, b'{"error":"not_a_string"}'
            elif self.path.endswith("/lost"):
                status, content = 503, b'{"error":"unknown_outcome"}'
            elif self.path.endswith("/unknown"):
                status, content = 404, b'{"error":"unknown_resource"}'
        elif (
            "format=fields" in self.path
            and not self.path.startswith("/events/")
            or self.path.startswith("/cluster/observe/")
        ):
            content = service_reply(self.path) + b"\n"
        elif "/sessionGet" in self.path or "/sessionAdd?" in self.path:
            content = b"+NDI.+c2Vlbg\n"  # 42, "seen"
        elif (
            self.path.startswith("/structures/set/")
            or any(f"/{op}?" in self.path for op in ("offer", "offerWait"))
            or re.match("/structures/multimap/[^/]+/(add|remove)/", self.path)
        ):
            content = b"42\n" if self.path.endswith("/size") else b"true\n"
        elif self.path.startswith("/events/"):
            status, content = 403, b"Forbidden"
            if self.headers.get("Accept") != "text/event-stream":
                status = 400
        elif "format=names" in self.path:
            content = b" a \n\nb\nc\td\n"
        elif "/datasets/jobs" in self.path:
            extra["X-Legio-Job-State"] = "RUNNING"
        elif any(
            f"/{op}/" in self.path
            for op in (
                "putIfAbsent",
                "putIfAbsentTtl",
                "putIfAbsentMaxIdle",
                "setTtl",
                "replace",
                "contains",
                "replaceIf",
                "removeIf",
                "evict",
            )
        ):
            content = b"true\n"
        elif "/putMaxIdle/" in self.path:
            status, content = (201, b"") if self.path.endswith("/created") else (200, b"Paris\n\n")
        elif "/peek?" in self.path:
            status, content = 204, b""
        elif "/download?" in self.path:
            content = b"\x00\xff\n"
        elif self.path.endswith("/missing"):
            status, content = 404, b""
        elif self.path.startswith("/maps/"):
            content = b"Paris\n\n"
        self.send_response(status)
        # BaseHTTPRequestHandler closes its HTTP/1.0 connection after this request.
        # Prevent the next client call from racing the socket teardown.
        self.send_header("Connection", "close")
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        for key, value in extra.items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(content)

    do_GET = do_PUT = do_POST = do_DELETE = respond

    def log_message(self, *args):
        pass


def cases(local):
    name = "été + /?%~*"
    yield "map", name
    yield "map", name, "QUORUM"
    yield "replicatedMap", name
    yield "map", name, "INTEGER", "TEXT"
    yield "map", name, "INTEGER", "TEXT", "ALL"
    yield "replicatedMap", name, "INTEGER", "TEXT"
    yield "map.replace", name, "", "é"
    yield "map.remove", name, "é"
    yield "map.getAll", ("a", "b", "absent")
    yield "map.putAll", {"a": "1", "b": ""}
    yield "map.removeAll", ("a", "b")
    yield "map.page", None, 2
    yield "map.page", "next", 2
    for key in ("missing", "empty", "unknown", "typed", "denied"):
        yield "map.get", key
    for key in ("created", "empty", "denied", "typed", "lost"):
        yield "map.put", key, "Paris"
    yield "map.remove", "empty"
    yield "map.remove", "missing"
    yield "map.put", "clé", "Paris", 0
    yield "map.put", "clé", "Paris", 1234
    yield "watch", name, "clé"
    yield "map.addEntryListener", {}, True
    yield "map.addEntryListener", {"key": "clé +"}, False
    yield "map.addEntryListener", {"where": "this = 'é' or __key >= 'a~*'"}, True
    yield "replicated.addEntryListener", {}, True
    yield "replicated.addEntryListener", {"key": "clé +"}, False
    yield "replicated.addEntryListener", {"where": "this = 'é' or __key >= 'a~*'"}, True
    for kind in ("crdtSet", "queue", "typedSet", "typedQueue"):
        yield kind + ".addItemListener", True
        yield kind + ".addItemListener", False
    yield "map.follow", "this = 'é' or __key >= 'a~*'"
    yield "counter", name
    yield "crdtSet", name
    yield "queue", name
    yield "queue", name, 5
    yield "topic", name, 5
    yield "multiMap", name
    yield "multiMap", name, "INTEGER", "TEXT"
    yield ("multiMap.name",)
    yield "multiMap.add", name, "é"
    yield "multiMap.values", name
    yield "multiMap.count", name
    yield "multiMap.remove", name, "é"
    yield "multiMap.removeAll", name
    yield "files", name
    for action in (
        "observe",
        "admin",
        "nextId",
        "fileTrees",
        "crdtSet.values",
        "queue.poll",
        "queue.peek",
        "queue.size",
        "topic.subscribe",
        "observe.info",
        "observe.clusterInfo",
        "observe.persistence",
        "observe.maintenanceStatus",
        "admin.acceptDataLoss",
    ):
        yield (action,)
    for kind in ("counter", "counterSession"):
        for op in ("get", "incrementAndGet", "decrementAndGet", "getAndIncrement", "getAndDecrement"):
            yield (kind + "." + op,)
        for op in ("addAndGet", "getAndAdd", "subtractAndGet", "getAndSubtract"):
            yield kind + "." + op, -7
        yield (kind + ".session",)
    yield ("counterSession.restart",)
    yield "crdtSet.add", "é"
    yield "crdtSet.remove", "é"
    yield "queue.offer", "é"
    yield "queue.offer", "é", 0
    yield "queue.offer", "é", 650
    yield "queue.poll", 215
    yield "crdtSet.contains", "é"
    yield ("crdtSet.size",)
    yield "crdtSet", name, "INTEGER"
    yield "queue", name, "INTEGER"
    yield "queue", name, 5, "INTEGER"
    yield "topic", name, 5, "INTEGER"
    for op in ("add", "remove", "contains"):
        yield "typedSet." + op, -7
    yield ("typedSet.size",)
    yield ("typedSet.values",)
    yield "typedQueue.offer", -7
    yield "typedQueue.offer", -7, 650
    yield ("typedQueue.poll",)
    yield "typedQueue.poll", 215
    yield ("typedQueue.peek",)
    yield ("typedQueue.size",)
    yield "typedTopic.publish", -7
    yield ("typedTopic.subscribe",)
    yield "typedTopic.subscribe", 6
    yield "topic.publish", "é"
    yield "topic.subscribe", 6
    for op in ("publishAll", "publishAllAsync"):
        yield "topic." + op, ["é", "", "a+b"]
        yield "typedTopic." + op, [-7, 8]
    yield "topic.publishAsync", "é"
    yield "typedTopic.publishAsync", -7
    for kind in ("topic", "typedTopic"):
        yield kind + ".addMessageListener", print
        yield kind + ".addMessageListener", 6, print
    yield "ringBuffer", name, 5
    yield "ringBuffer", name, 5, "INTEGER"
    yield ("ringBuffer.name",)
    yield ("ringBuffer.capacity",)
    yield "ringBuffer.add", "é"
    yield "ringBuffer.add", "é", "OVERWRITE_OLDEST"
    yield "ringBuffer.add", "é", "REFUSE"
    yield "ringBuffer.read", -1, 7
    yield "ringBuffer.read", 9, 7, 650
    yield "ringBuffer.readOne", 9
    yield "ringBuffer.readOne", 9, 0
    yield ("ringBuffer.bounds",)
    yield "list", name
    yield "list", name, "INTEGER"
    yield ("list.name",)
    yield "list.add", "é"
    yield "list.add", 3, "é"
    yield "list.get", 3
    yield "list.set", 3, "é"
    yield "list.remove", 3
    yield ("list.size",)
    yield "list.page", None, 64
    yield "list.page", "7.1f", 10000
    yield "observe.jvmInfo", "uuid"
    yield "observe.stats", name
    yield "observe.route", name, "clé"
    yield "observe.indexes", name
    yield "admin.changeIndex", name, "city", "HASH"
    yield "admin.changeIndex", name, "city", None
    yield "admin.loadAll", name
    yield "admin.setAttribute", "site", "Paris"
    yield "admin.setClusterState", "ACTIVE"
    yield "admin.backupMaps", name
    yield "admin.restoreMaps", name
    yield "admin.restoreMaps", name, "ALLOW_VOLATILE_MAPS"
    for action in (
        "previewMaintenance",
        "startMaintenance",
        "resumeMember",
        "shutdownAfterMaintenance",
    ):
        yield "admin." + action, "uuid"
    yield ("close",)
    yield ("reports",)
    yield ("workflows",)
    yield ("observe.mapNames",)
    yield ("observe.maps",)
    yield "admin.backupMaps", None
    yield "admin.deploy", name, local
    for fmt in ("JSON", "TEXT"):
        yield "reports.info", fmt
        yield "reports.persistence", fmt
        yield "reports.attribute", name, fmt
        for view in ("MEMBERS", "PARTITIONS", "QUORUM", "MIGRATIONS", "STATE", "METRICS"):
            yield "reports.cluster", view, fmt
        for op in ("STATUS", "PREVIEW", "START", "RESUME", "STOP", "RESTART"):
            yield "reports.maintenance", "uuid" if op == "STATUS" else "uuid@7", op, fmt
        yield "reports.restart", "uuid@7", "8g", fmt
        yield "reports.datasets", None, fmt
        yield "reports.datasets", name, fmt
        yield "reports.outcome", name, fmt
        for verb in ("check", "submit"):
            yield "workflows." + verb, "format: 1 # é*~", {"day": "2026-12-31", "city": "Nîmes +&"}, fmt
        yield "workflows.status", name, fmt
    for kind in ("map", "replicated"):
        yield kind + ".get", name
        yield kind + ".put", name, "é"
        yield (kind + ".name",)
        yield kind + ".remove", name
        yield kind + ".containsKey", name
        yield (kind + ".size",)
        yield (kind + ".clear",)
        for columns in ("KEYS", "ENTRIES"):
            yield (
                "observe.page",
                name,
                "PARTITIONED" if kind == "map" else "REPLICATED",
                columns,
                name,
                1,
                15,
            )
    yield ("capabilities",)
    yield "map.putIfAbsent", name, "é"
    yield "map.putIfAbsent", name, "é", 0
    yield "map.putIfAbsent", name, "é", 1234
    yield "map.putIfAbsent", name, "é", 1234, 0
    yield "map.put", name, "é", 0, 1234
    yield "map.put", "created", "é", 1234, 5678
    yield "map.setTtl", name, 0
    yield "map.setTtl", name, 1234
    yield "map.removeAll", {"where": "this = 'é' and __key < 'a~*'"}
    yield "map.executeOnEntries", Processor("SET", "é\n"), "this = 'x' or this = ''"
    yield "map.executeOnEntries", Processor("REMOVE"), "*"
    yield "map.evict", name
    yield ("map.evictAll",)
    yield "map.putTransient", name, "é"
    yield "map.putTransient", name, "é", 0
    yield "map.putTransient", name, "é", 1234
    yield ("map.flush",)
    yield "map.loadAll", ("a", "b"), True
    yield "map.loadAll", ("a", "absent"), False
    yield "map.replace", name, "é"
    for action in ("list", "directory", "stat", "preview", "delete", "createDirectories"):
        yield "files." + action, "/a b"
    yield "files.move", "/a b", "/c"
    yield "files.upload", "/a b", local
    yield "files.download", "/a b", local.with_suffix(".out")
    yield ("compute",)
    yield "openSession", 30000
    yield "compute.query", Query(name, "this = 'Lyon'", ["__key", "this"]), None, 32
    yield "compute.query", Query(name, aggregate="SUM", field="price", group="city"), "cursor", 1
    yield "compute.describe", name, "é", None, 5
    edit = Processor("APPEND", "é")
    yield "compute.executeOnKey", name, "key", edit
    yield "compute.executeOnKeys", name, ["a", "b"], edit
    yield "compute.executeOnEntries", name, Processor("REMOVE")
    task = Task("app", "example.MemberName")
    yield "compute.execute", task, Destination("KEY", map=name, key="k")
    yield "compute.submit", "id", task
    yield "compute.submitDetached", "id", task, ["b", "c"], ["operations"]
    yield "compute.submitDetached", "id", task, [], []
    yield "compute.submitDetached", "id", task, [], [], 300000
    yield "compute.submitTask", "id", task
    yield "compute.submitTask", "id", task, ["b", "c"], ["operations"], 300000
    for op in ("taskStatus", "readResult", "takeResult", "cancelTask", "releaseResult"):
        yield "compute." + op, "id"
    yield "compute.freezeCode", [local]
    yield "compute.freezeCode", [local, local]
    yield "compute.freezeMap", name, "positions/v1"
    yield "compute.submitDurable", DurableRequest("id", "app.Shock", 0, 9, "out", "a" * 64)
    yield (
        "compute.submitDurable",
        DurableRequest(
            "id",
            "app.Shock",
            5,
            900,
            name,
            "a" * 64,
            {"seed": "42", "rate": "-0.5", "label": "é + ~*=&"},
            ["positions/v1", "rates"],
            ["b", "c"],
            ["operations"],
            300000,
            2,
            3000,
            100,
        ),
    )
    yield "compute.service", "id", task
    yield "compute.schedule", "id", "0 1 * * *", task
    for when in (
        Schedule.after(0),
        Schedule.after(1500),
        Schedule.cron("30 0 1 * * *"),
        Schedule.fixed_rate(60_000),
        Schedule.fixed_delay(3_661_020, 90_000),
    ):
        yield "compute.schedule", "id", when, task
    yield "compute.runs", "id"
    for op in ("jobs", "datasets", "streams", "applications"):
        yield ("compute." + op,)
    for op in (
        "job",
        "dataset",
        "outcome",
        "result",
        "cancel",
        "removeJob",
        "undeploy",
        "cancelDataset",
        "stream",
        "cancelStream",
    ):
        yield "compute." + op, "id"
    yield "compute.durableProgress", "id"
    yield "compute.batch", "id"
    yield "compute.batchPage", "id", "v1", 5, 2
    yield "compute.controlBatch", "id", "v1", "PAUSE"
    yield "compute.count", name, "COUNT"
    yield "compute.startDataset", name, "DISTINCT"
    yield "compute.startStream", Pipeline("pipe", "in", 8, "out", 16, "keep")
    yield ("cp.renew",)
    yield ("cp.close",)
    yield "atomicReference", name
    yield "atomicReference", name, "INTEGER"
    yield ("reference.get",)
    for value in ("é", "", None):
        yield "reference.set", value
        yield "reference.getAndSet", value
        yield "reference.compareAndSet", value, "after"
    yield "reference.compareAndSet", "before", None
    yield "countDownLatch", name
    yield "latch.trySetCount", 3
    yield ("latch.countDown",)
    yield ("latch.getCount",)
    for millis in (0, 250):
        yield "latch.await", millis
    yield ("objects",)
    yield ("objects.list",)
    yield "objects.list", "cp-map"
    yield "objects.statistics", "map", name
    yield "objects.destroy", "queue", name
    yield "cp.tryLock", name, 650
    yield "cp.tryAcquire", name, 2, 500
    for op in ("unlock", "isLocked", "get", "availablePermits", "mapKeys", "mapSize"):
        yield "cp." + op, name
    for op in ("initSemaphore", "release", "set", "addAndGet", "getAndAdd"):
        yield "cp." + op, name, 4
    yield "cp.tryAcquire", name, 500
    yield "cp.release", name
    yield "cp.drainPermits", name
    yield "cp.increasePermits", name, 4
    yield "cp.reducePermits", name, 4
    yield "cp.compareAndSet", name, 3, 7
    yield "cp.mapGet", name, "key"
    yield "cp.mapPut", name, "key", ""
    yield "cp.mapRemove", name, "key"
    yield "cp.mapCompareAndSet", name, "key", None, "after"
    yield "cp.mapPutIfAbsent", name, "clé", ""
    yield "cp.mapSet", name, "clé", ""
    yield "cp.mapDelete", name, "clé"
    yield "cp.map", name, "INTEGER", "TEXT"
    yield "typedSessionMap.get", "clé"
    yield "typedSessionMap.put", "clé", -7
    yield "typedSessionMap.remove", "clé"
    for op in ("compareAndSet", "update"):
        yield "typedSessionMap." + op, "clé", 42, -7
        yield "typedSessionMap." + op, "clé", None, 42
        yield "typedSessionMap." + op, "clé", 42, None
    yield "typedSessionMap.putIfAbsent", "clé", -7
    yield "typedSessionMap.set", "clé", -7
    yield "typedSessionMap.delete", "clé"
    yield ("typedSessionMap.size",)
    yield ("typedSessionMap.keys",)
    yield "cp.transact", [Update(name, "key", None, "v"), Update("other", "clé", "value", None)]


def render(value):
    if dataclasses.is_dataclass(value):

        def field(f):
            key = re.sub(r"_([a-z])", lambda m: m[1].upper(), f.name)
            return key + "=" + render(getattr(value, f.name))

        return (
            type(value).__name__
            + "["
            + ", ".join(field(f) for f in dataclasses.fields(value))
            + "]"
        )
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, list):
        return "[" + ", ".join(map(render, value)) + "]"
    if isinstance(value, dict):
        return "{" + ", ".join(k + "=" + render(v) for k, v in sorted(value.items())) + "}"
    if isinstance(value, (MapView, ReplicatedMap)):
        return "MapView"
    return "null" if value is None else str(value)


def described():
    """Match the requests the OpenAPI describes, as method and path without its query."""
    requests, path, listed = [], None, False
    for line in Path("clients/openapi.yaml").read_text(encoding="utf-8").splitlines():
        if line.startswith("components:"):
            break
        if found := re.fullmatch(r"  (/\S*):", line):
            path, operations = found[1], []
        elif found := re.fullmatch(r"    (get|put|post|delete):", line):
            requests.append((found[1].upper(), path, operations))
        elif path and "{operation}" in path:
            # The operations of a family are the values of its only enumeration.
            if found := re.search(r"\benum: \[([^\]]*)]", line):
                operations += found[1].split(", ")
            elif listed and (found := re.fullmatch(r" +- (\S+)", line)):
                operations.append(found[1])
            listed = line.strip() == "enum:" or listed and line.strip().startswith("- ")
    patterns = []
    for method, path, operations in requests:
        known = "(" + "|".join(map(re.escape, operations)) + ")"
        parts = [
            known if part == "{operation}" else "[^/]+" if part.startswith("{") else re.escape(part)
            for part in path.split("/")
        ]
        patterns.append(method + " " + "/".join(parts))
    return re.compile("|".join(patterns))


def run(server, local):
    local.write_bytes(b"\x00\xff\n")
    url = f"http://127.0.0.1:{server.server_port}"
    server.calls = []
    lines, results, calls = [], [], []
    covered = {}
    for action, *args in cases(local):
        kind, _, method = action.rpartition(".")
        types = []
        for arg in args:
            if isinstance(arg, bool):
                types.append("boolean")
            elif arg is print and method == "addMessageListener":
                types.append("TopicListener")
            elif isinstance(arg, int):
                types.append(
                    {
                        "addAndGet": "long",
                        "getAndAdd": "long",
                        "subtractAndGet": "long",
                        "getAndSubtract": "long",
                        "subscribe": "long",
                        "addMessageListener": "long",
                        "poll": "Duration",
                        "offer": "Duration",
                        "put": "Duration",
                        "putIfAbsent": "Duration",
                        "setTtl": "Duration",
                        "putTransient": "Duration",
                        "await": "Duration",
                    }.get(method, "int")
                )
            elif dataclasses.is_dataclass(arg):
                types.append(type(arg).__name__)
            elif isinstance(arg, Path):
                types.append("Path")
            elif isinstance(arg, list):
                types.append("List")
            elif arg is print:
                types.append("Consumer")
            else:
                types.append("String")
        if method in ("tryLock", "tryAcquire", "openSession") or (
            method in ("submitDetached", "submitTask") and len(args) == 5
        ):
            types[-1] = "Duration"
        if kind == "cp" and method in ("set", "addAndGet", "getAndAdd", "compareAndSet"):
            types = ["String"] + ["long"] * (len(args) - 1)
        if kind.startswith("typed") and args and method not in ("poll", "subscribe", "addMessageListener"):
            types[0] = "List" if isinstance(args[0], list) else "Integer"
        if kind == "typedSessionMap":
            types = ["String", "Integer", "Integer"][: len(args)]
        if kind == "ringBuffer" and method == "add":
            types[1:] = ["Overflow"] * (len(args) - 1)
        if kind == "ringBuffer" and method in ("read", "readOne"):
            types = ["long"] + (["int"] if method == "read" else [])
            types += ["Duration"] * (len(args) - len(types))
        if method in ("crdtSet", "queue", "topic", "ringBuffer", "list") and args[-1:] == ["INTEGER"]:
            types[-1] = "Codec"
        if kind == "observe" and method == "page":
            types[1:3] = ["MapKind", "Columns"]
        if kind == "reports":
            types[-1] = "Format"
            if method == "cluster":
                types[0] = "View"
            if method == "maintenance":
                types[1] = "MaintenanceAction"
        if kind == "workflows":
            types = ["String"] * (len(args) - 1) + ["Format"]
            if method != "status":
                types[1] = "Map"
        if method == "freezeCode":
            types = ["Path[]"]
        if kind == "compute" and method == "batchPage":
            types[2] = "long"
        if kind == "compute" and method == "controlBatch":
            types[2] = "BatchAction"
        if kind == "compute" and method in ("count", "startDataset"):
            types[-1] = "Action"
        if method in ("map", "replicatedMap", "multiMap"):
            types = (
                ["String"]
                + (["Codec", "Codec"] if len(args) >= 3 else [])
                + (["Consistency"] if len(args) in (2, 4) else [])
            )
        if method == "atomicReference":
            types = ["String", "Codec"][: len(args)]
        if method in ("getAll", "removeAll") and kind != "multiMap":
            types = ["Set"]
        if method == "putAll":
            types = ["Map"]
        named = {}
        if method == "removeAll" and isinstance(args[0], dict):
            types, named, args = ["MapPredicate"], args[0], []
        if kind == "map" and method == "executeOnEntries":
            types[-1] = "MapPredicate"
        if kind == "map" and method == "loadAll":
            types = ["Set", "boolean"]
        if method in (
            "jvmInfo",
            "previewMaintenance",
            "startMaintenance",
            "resumeMember",
            "shutdownAfterMaintenance",
        ):
            types = ["Target"]
        if method == "setClusterState":
            types = ["State"]
        if method == "restoreMaps" and len(args) == 2:
            types[-1] = "Restore"
        if method == "changeIndex":
            types[-1] = "IndexType"
        wire = [*args, *named.values()]
        if method == "addEntryListener":
            selected, include = args
            types = [{"key": "String", "where": "MapPredicate"}[k] for k in selected]
            types += ["MapListener", "boolean"]
            wire = [*selected.values(), "listener", include]
        if method == "addItemListener":
            types = ["ItemListener", "boolean"]
            wire = ["listener", *args]
        if method == "follow":
            types = ["MapPredicate", "MapFollower"]
            wire = [*args, "follower"]
        fields = [kind or "client", method + "(" + ",".join(types) + ")"]
        for arg in wire:
            if dataclasses.is_dataclass(arg):
                arg = arg._wire()
            if method == "transact":
                arg = ",".join(change._wire() for change in arg)
            if isinstance(arg, tuple):
                arg = ",".join(arg)
            if isinstance(arg, dict):
                arg = ",".join(k + "=" + v for k, v in arg.items())
            fields.append(
                "<null>" if arg is None else ",".join(map(str, arg)) if isinstance(arg, list) else render(arg)
            )
        lines.append("\t".join(fields))
        events = []
        with Nuntius(url, token="test-token") as client:
            target = client
            if kind == "map":
                target = client.map("a /é", "AVAILABLE")
            if kind == "replicated":
                target = client.replicated_map("a /é")
            if kind in ("topic", "queue"):
                target = getattr(client, kind)("a /é", 5)
            if kind in ("counter", "files"):
                target = getattr(client, kind)("a /é")
            if kind == "counterSession":
                target = client.counter("a /é").session()
            if kind == "crdtSet":
                target = client.crdt_set("a /é")
            if kind == "multiMap":
                target = client.multi_map("a /é")
            if kind == "reference":
                target = client.atomic_reference("a /é")
            if kind == "latch":
                target = client.count_down_latch("a /é")
            if kind == "ringBuffer":
                target = client.ring_buffer("a /é", 5)
            if kind == "list":
                target = client.list("a /é")
            if kind == "cp":
                target = client.open_session(30000)
            if kind == "typedSet":
                target = client.crdt_set("typed", INTEGER)
            if kind == "typedQueue":
                target = client.queue("typed", 5, codec=INTEGER)
            if kind == "typedTopic":
                target = client.topic("typed", 5, codec=INTEGER)
            if kind == "typedSessionMap":
                target = client.open_session(30000).map("typed", TEXT, INTEGER)
            if kind in ("observe", "admin", "compute", "reports", "objects", "workflows"):
                target = getattr(client, kind)()
            if types == ["Target"]:
                args = [Target(args[0], 7)]
            python_name = re.sub(r"[A-Z]", lambda m: "_" + m[0].lower(), method)
            python_name = {"await": "wait"}.get(python_name, python_name)  # a Python keyword
            if kind == "list" and method == "add" and len(args) == 2:
                python_name = "insert"
            function = getattr(target, python_name)
            covered.setdefault(type(target), set()).add(python_name)
            try:
                if method in ("map", "replicatedMap", "multiMap") and len(args) >= 3:
                    result = function(args[0], *args[3:], keys=INTEGER, values=TEXT)
                elif types and types[-1] == "Codec":
                    result = function(*args[:-1], codec=INTEGER)
                elif method == "addEntryListener":
                    result = function(events.append, include_value=include, **selected)
                elif method == "follow":
                    told = ("on_entry", "on_removed", "on_stale", "on_loaded")
                    result = function(*args, **dict.fromkeys(told, events.append))
                elif method == "tryAcquire" and len(args) == 2:
                    result = function(args[0], timeout_millis=args[1])
                elif method == "addMessageListener":
                    result = function(events.append, *args[:-1])
                elif method == "addItemListener":
                    result = function(events.append, include_value=args[0])
                else:
                    result = function(*(events.append if a is print else a for a in args), **named)
                if isinstance(result, Future):
                    result = result.result()
                # Client shutdown is best effort. A close failure must fail the parity check.
                if kind == "cp":
                    target.close()
                if not kind and method == "openSession":
                    result.close()
                if not kind and method in (
                    "compute",
                    "openSession",
                    "reports",
                    "workflows",
                    "observe",
                    "objects",
                    "admin",
                    "files",
                    "queue",
                    "topic",
                    "counter",
                    "crdtSet",
                    "multiMap",
                    "atomicReference",
                    "countDownLatch",
                    "ringBuffer",
                    "list",
                ):
                    result = "ServiceView"
                if kind == "counterSession" and method == "restart":
                    target.get()
                if isinstance(result, (SessionMap, CounterSession)):
                    result = "ServiceView"
                if dataclasses.is_dataclass(result) and not isinstance(result, MapPage):
                    result = render(result)
                if isinstance(result, dict):
                    result = "{" + ", ".join(k + "=" + v for k, v in result.items()) + "}"
                if isinstance(result, frozenset):
                    result = ",".join(sorted(result))
                if isinstance(result, MapPage):
                    result = (
                        "["
                        + ", ".join(k + "=" + v for k, v in result.items)
                        + "]/"
                        + render(result.next)
                    )
            except LegioError as error:
                result = f"HTTP {error.status}"
            kind = "none" if result is None else type(result).__name__
            if isinstance(result, (MapView, ReplicatedMap)):
                kind = "str"
            results.append(kind + ":" + render(result) + " " + render(events))
        calls.extend(server.calls)
        server.calls = []
    for resource, names in covered.items():
        public = {
            name
            for name in dir(resource)
            if not name.startswith("_") and callable(getattr(resource, name))
        }
        if missing := public - names:
            raise AssertionError(
                f"Missing Java parity cases for {resource.__name__}: {sorted(missing)}"
            )
    output = local.with_suffix(".out")
    assert output.read_bytes() == local.read_bytes()
    output.unlink()
    process = subprocess.run(
        [
            "java",
            "-cp",
            os.pathsep.join(f"legio-{name}/build/classes/java/main" for name in ("api", "operations-api", "nuntius")),
            "clients/parity/Reference.java",
            url,
        ],
        input="\n".join(lines) + "\n",
        text=True,
        stdout=subprocess.PIPE,
        check=True,
        timeout=90,
    )
    reports = process.stdout.splitlines()
    print(reports.pop())
    for line, expected, actual in zip(lines, reports, results, strict=True):
        expected = bytes.fromhex(expected).decode()
        if expected != actual:
            raise AssertionError((line, expected, actual))
    for java, python in zip(server.calls, calls, strict=True):
        if java != python:
            raise AssertionError((java, python))
    assert output.read_bytes() == local.read_bytes()
    sent = {method + " " + path.partition("?")[0] for method, path, *_ in calls}
    known = described()
    if missing := [request for request in sorted(sent) if not known.fullmatch(request)]:
        raise AssertionError("Missing in clients/openapi.yaml:\n" + "\n".join(missing))
    print(f"{len(lines)} cases, {len(calls)} matching HTTP requests")


if __name__ == "__main__":
    with (
        HTTPServer(("127.0.0.1", 0), Fixture) as server,
        tempfile.TemporaryDirectory() as directory,
    ):
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            run(server, Path(directory) / "sample.bin")
        finally:
            server.shutdown()
            thread.join()
