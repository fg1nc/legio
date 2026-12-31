"""Portable service views. All views share the lifetime and credentials of the client."""

from __future__ import annotations

import base64
import logging
import queue
import re
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Generic, Literal
from urllib.parse import quote_plus

from ._http import LegioError, UnsupportedCapability, _encode, _option, _segment, _text
from ._maps import MAX_ENTRIES, Codec, K, V, field

if TYPE_CHECKING:
    from .nuntius import Nuntius

COUNTER_SESSION = "counter-session/1"
QUEUE_OFFER_WAIT = "queue-offer-wait/1"
LIST = "list/1"
MULTIMAP = "multimap/1"
RINGBUFFER = "ringbuffer/1"
SET_CONTAINS = "set-contains/1"
SET_SIZE = "set-size/1"
TOPIC_PUBLISH_ALL = "topic-publish-all/1"
QUEUE_ITEM_LISTENER = "queue-item-listener/1"
SET_ITEM_LISTENER = "set-item-listener/1"
_LOG = logging.getLogger("legio_client")


def _fields(line: str) -> list[str | None]:
    def decode(part: str) -> str | None:
        if part == "~":
            return None
        if not part.startswith("+"):
            raise ValueError("Invalid service response")
        return base64.b64decode(
            part[1:] + "=" * (-len(part[1:]) % 4), altchars=b"-_", validate=True
        ).decode()

    return [decode(part) for part in line.split(".")] if line else []


def _required(text: str | None) -> str:
    if text is None:
        raise ValueError("Missing service field")
    return text


def _strings(line: str) -> list[str]:
    return [_required(f) for f in _fields(line)]


def _boolean(text: str) -> bool:
    if text not in ("true", "false"):
        raise ValueError("Invalid boolean")
    return text == "true"


def _name(name: str) -> str:
    _segment(name)
    if not name.strip() or name.startswith("__legio"):
        raise ValueError("Invalid name")
    return _encode(name)


@dataclass(frozen=True)
class Target:
    uuid: str
    generation: int

    def __post_init__(self) -> None:
        if not self.uuid.strip() or "@" in self.uuid:
            raise ValueError("Invalid target")

    @staticmethod
    def _read(line: str) -> Target:
        f = _fields(line)
        if len(f) != 2:
            raise ValueError("Invalid Target")
        return Target(_required(f[0]), int(_required(f[1])))


@dataclass(frozen=True)
class MemberView:
    target: Target
    address: str
    lite: bool
    local: bool
    state: str
    primaries: int
    backups: int
    storage: Storage | None

    @staticmethod
    def _read(line: str) -> MemberView:
        f = _fields(line)
        if len(f) != 8:
            raise ValueError("Invalid MemberView")
        return MemberView(
            Target._read(_required(f[0])),
            _required(f[1]),
            _boolean(_required(f[2])),
            _boolean(_required(f[3])),
            _required(f[4]),
            int(_required(f[5])),
            int(_required(f[6])),
            Storage._read(_required(f[7])) if f[7] is not None else None,
        )


@dataclass(frozen=True)
class Storage:
    entries: int
    bytes: int
    backup_entries: int
    backup_bytes: int
    blocks: int
    block_bytes: int

    @staticmethod
    def _read(line: str) -> Storage:
        f = _fields(line)
        if len(f) != 6:
            raise ValueError("Invalid Storage")
        return Storage(
            int(_required(f[0])),
            int(_required(f[1])),
            int(_required(f[2])),
            int(_required(f[3])),
            int(_required(f[4])),
            int(_required(f[5])),
        )


@dataclass(frozen=True)
class Snapshot:
    cluster_name: str
    version: str
    state: str
    ready: bool
    in_maintenance: bool
    complete: bool
    partition_count: int
    backup_count: int
    partitions_at_risk: int
    blocks_at_risk: int
    members: list[MemberView]

    def local(self) -> Target:
        return next(m.target for m in self.members if m.local)

    @staticmethod
    def _read(line: str) -> Snapshot:
        f = _fields(line)
        if len(f) != 11:
            raise ValueError("Invalid Snapshot")
        return Snapshot(
            _required(f[0]),
            _required(f[1]),
            _required(f[2]),
            _boolean(_required(f[3])),
            _boolean(_required(f[4])),
            _boolean(_required(f[5])),
            int(_required(f[6])),
            int(_required(f[7])),
            int(_required(f[8])),
            int(_required(f[9])),
            [MemberView._read(v) for v in _required(f[10]).splitlines()],
        )


@dataclass(frozen=True)
class Jvm:
    uuid: str
    generation: int
    sampled_at: int
    java_version: str
    uptime_ms: int
    cpu_percent: int
    heap_used: int
    heap_max: int
    direct_bytes: int
    threads: int
    collections: int
    collection_ms: int

    @staticmethod
    def _read(line: str) -> Jvm:
        f = _fields(line)
        if len(f) != 12:
            raise ValueError("Invalid Jvm")
        return Jvm(
            _required(f[0]),
            int(_required(f[1])),
            int(_required(f[2])),
            _required(f[3]),
            int(_required(f[4])),
            int(_required(f[5])),
            int(_required(f[6])),
            int(_required(f[7])),
            int(_required(f[8])),
            int(_required(f[9])),
            int(_required(f[10])),
            int(_required(f[11])),
        )


@dataclass(frozen=True)
class Persistence:
    observer: Target
    phase: str
    awaited_members: list[str]
    lost_partitions: list[int]
    lost_members: list[str]
    deadline: str | None

    @staticmethod
    def _read(line: str) -> Persistence:
        f = _fields(line)
        if len(f) != 6:
            raise ValueError("Invalid Persistence")
        return Persistence(
            Target._read(_required(f[0])),
            _required(f[1]),
            _strings(_required(f[2])),
            [int(v) for v in _strings(_required(f[3]))],
            _strings(_required(f[4])),
            f[5],
        )


@dataclass(frozen=True)
class Health:
    observer: Target
    has_quorum: bool
    entries: int
    backup_entries: int
    memory_bytes: int
    hits: int
    misses: int
    puts: int
    removals: int
    expirations: int
    evictions: int
    processor_runs: int
    events: int
    listeners: int
    pending_store_writes: int

    @staticmethod
    def _read(line: str) -> Health:
        f = _fields(line)
        if len(f) != 15:
            raise ValueError("Invalid Health")
        return Health(
            Target._read(_required(f[0])),
            _boolean(_required(f[1])),
            int(_required(f[2])),
            int(_required(f[3])),
            int(_required(f[4])),
            int(_required(f[5])),
            int(_required(f[6])),
            int(_required(f[7])),
            int(_required(f[8])),
            int(_required(f[9])),
            int(_required(f[10])),
            int(_required(f[11])),
            int(_required(f[12])),
            int(_required(f[13])),
            int(_required(f[14])),
        )


@dataclass(frozen=True)
class Route:
    observer: Target
    partition: int
    owner_uuid: str | None

    @staticmethod
    def _read(line: str) -> Route:
        f = _fields(line)
        if len(f) != 3:
            raise ValueError("Invalid Route")
        return Route(Target._read(_required(f[0])), int(_required(f[1])), f[2])


@dataclass(frozen=True)
class Index:
    path: str
    type: str

    @staticmethod
    def _read(line: str) -> Index:
        f = _fields(line)
        if len(f) != 2:
            raise ValueError("Invalid Index")
        return Index(_required(f[0]), _required(f[1]))


@dataclass(frozen=True)
class Maintenance:
    observer: Target
    phase: str
    partitions: int
    blocks: int
    block_bytes: int
    checked_at: int
    reason: str

    @staticmethod
    def _read(line: str) -> Maintenance:
        f = _fields(line)
        if len(f) != 7:
            raise ValueError("Invalid Maintenance")
        return Maintenance(
            Target._read(_required(f[0])),
            _required(f[1]),
            int(_required(f[2])),
            int(_required(f[3])),
            int(_required(f[4])),
            int(_required(f[5])),
            _required(f[6]),
        )


@dataclass(frozen=True)
class Destination:
    uuid: str
    address: str
    copies: int
    primaries: int
    live_bytes: int
    block_bytes: int
    native_bytes: int

    @staticmethod
    def _read(line: str) -> Destination:
        f = _fields(line)
        if len(f) != 7:
            raise ValueError("Invalid Destination")
        return Destination(
            _required(f[0]),
            _required(f[1]),
            int(_required(f[2])),
            int(_required(f[3])),
            int(_required(f[4])),
            int(_required(f[5])),
            int(_required(f[6])),
        )


@dataclass(frozen=True)
class Plan:
    target: Target
    checked_at: int
    destinations: list[Destination]
    reason: str

    @staticmethod
    def _read(line: str) -> Plan:
        f = _fields(line)
        if len(f) != 4:
            raise ValueError("Invalid Plan")
        return Plan(
            Target._read(_required(f[0])),
            int(_required(f[1])),
            [Destination._read(v) for v in _required(f[2]).splitlines()],
            _required(f[3]),
        )


@dataclass(frozen=True)
class Backup:
    name: str
    created_at: str
    partitions: int
    maps: list[str]
    entries: int
    bytes: int
    took: str
    directory: str

    @staticmethod
    def _read(line: str) -> Backup:
        f = _fields(line)
        if len(f) != 8:
            raise ValueError("Invalid Backup")
        return Backup(
            _required(f[0]),
            _required(f[1]),
            int(_required(f[2])),
            _strings(_required(f[3])),
            int(_required(f[4])),
            int(_required(f[5])),
            _required(f[6]),
            _required(f[7]),
        )


@dataclass(frozen=True)
class Event(Generic[V]):
    cursor: int
    kind: str
    key: str | None
    old_value: str | None
    value: V | None
    partition: int
    count: int

    @staticmethod
    def _read(line: str) -> Event[str]:
        f = _fields(line)
        if len(f) != 7:
            raise ValueError("Invalid Event")
        return Event(
            int(_required(f[0])),
            _required(f[1]),
            f[2],
            f[3],
            f[4],
            int(_required(f[5])),
            int(_required(f[6])),
        )


@dataclass(frozen=True)
class ItemEvent(Generic[V]):
    """One element that entered (`kind` ADDED) or left (REMOVED) a queue or a set."""

    kind: str
    value: V | None


@dataclass(frozen=True)
class FileInfo:
    directory: bool
    size: int
    modified: str

    @staticmethod
    def _read(line: str) -> FileInfo:
        f = _fields(line)
        if len(f) != 3:
            raise ValueError("Invalid FileInfo")
        return FileInfo(_boolean(_required(f[0])), int(_required(f[1])), _required(f[2]))


@dataclass(frozen=True)
class Preview:
    text: str
    truncated: bool

    @staticmethod
    def _read(line: str) -> Preview:
        f = _fields(line)
        if len(f) != 2:
            raise ValueError("Invalid Preview")
        return Preview(_required(f[0]), _boolean(_required(f[1])))


@dataclass(frozen=True)
class Item:
    name: str
    info: FileInfo


class Feed(Generic[V]):
    """One bounded reader per subscription. Always close the feed or use a with block."""

    def __init__(self, client: Nuntius, path: str, codec: Codec[V], cursor: int = -1):
        if cursor < -1:
            raise ValueError("Invalid cursor")
        self.cursor = cursor
        self.stopped = threading.Event()
        self.ready = threading.Event()
        self._codec = codec
        self._events: queue.Queue[Event[str]] = queue.Queue(64)
        self._failure: Exception | None = None
        self._client = client
        if client._closed:
            raise RuntimeError("Client is closed")
        client._feeds.add(self)

        def read() -> None:
            try:
                client._follow(path, self._receive, self)
            except Exception as exc:  # noqa: BLE001 - forward reader failures to poll
                self._failure = exc
            finally:
                self.ready.set()
                client._feeds.discard(self)

        threading.Thread(target=read, daemon=True).start()
        try:
            self.ready.wait()
            self._check()
        except BaseException:
            self.close()
            raise

    def _receive(self, line: str) -> None:
        event = Event._read(line)
        while not self.stopped.is_set():
            try:
                self._events.put(event, timeout=0.25)
                return
            except queue.Full:
                continue

    def _check(self) -> None:
        if self._client._closed or self.stopped.is_set():
            raise RuntimeError("Feed closed")
        if self._failure and self._events.empty():
            raise self._failure

    def poll(self) -> Event[V] | None:
        self._check()
        try:
            event = self._events.get(timeout=0.25)
        except queue.Empty:
            self._check()
            return None
        return Event(
            event.cursor,
            event.kind,
            event.key,
            event.old_value,
            None if event.value is None else self._codec.decode(event.value),
            event.partition,
            event.count,
        )

    def close(self) -> None:
        self.stopped.set()
        self.ready.set()
        self._client._feeds.discard(self)

    def __enter__(self) -> Feed[V]:  # noqa: PYI034 - Python 3.10
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class Registration:
    """A registered listener or follower. Close it, or use a with block, to stop its calls."""

    def __init__(
        self,
        client: Nuntius,
        path: str,
        cursor: int,
        capability: str | None,
        receive: Callable[[Any], None],
        on_end: Callable[[Exception], object] | None,
        read_line: Callable[[str], Any] = Event._read,
        on_broken: Callable[[int], object] | None = None,
    ):
        self.cursor = cursor
        self.stopped = threading.Event()
        self.ready = threading.Event()
        self._client = client
        self._receive = receive
        self._read = read_line
        self._on_broken = on_broken
        self._refusal: Exception | None = None
        client._feeds.add(self)

        def read() -> None:
            try:
                client._follow(path, self._line, self, capability)
            except Exception as exc:  # noqa: BLE001 - raised by the constructor or given to on_end
                if not self.ready.is_set():
                    self._refusal = exc
                elif not (self.stopped.is_set() or client._closed or on_end is None):
                    self._call(on_end, exc)
            finally:
                self.ready.set()
                client._feeds.discard(self)

        threading.Thread(target=read, daemon=True).start()
        try:
            self.ready.wait()
            if self._refusal:
                raise self._refusal
        except BaseException:
            self.close()
            raise

    def _line(self, line: str) -> None:
        event = self._read(line)
        if not self.stopped.is_set():
            self._call(self._receive, event)

    def _broken(self) -> None:
        """The stream broke, and is opened again."""
        if self._on_broken is not None and not self.stopped.is_set():
            self._call(self._on_broken, -1)

    @staticmethod
    def _call(callback: Callable[[Any], object], argument: object) -> None:
        try:
            callback(argument)
        except Exception:
            _LOG.exception("A listener failed")

    def close(self) -> None:
        self.stopped.set()
        self.ready.set()
        self._client._feeds.discard(self)

    def __enter__(self) -> Registration:  # noqa: PYI034 - Python 3.10
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def _register(
    client: Nuntius,
    path: str,
    capability: str | None,
    receive: Callable[[Any], None],
    on_end: Callable[[Exception], object] | None,
    cursor: int = -1,
    read_line: Callable[[str], Any] = Event._read,
    on_broken: Callable[[int], object] | None = None,
) -> Registration:
    # A server counts a stream just closed until it writes to it again: wait for its place.
    deadline = time.monotonic() + 6
    while True:
        try:
            return Registration(client, path, cursor, capability, receive, on_end, read_line, on_broken)
        except LegioError as error:
            # An optional operation has a route of its own: an older server does not know it.
            if capability is not None and error.status in (404, 405):
                raise UnsupportedCapability(capability) from error
            if error.status != 429 or time.monotonic() > deadline:
                raise
        time.sleep(0.25)


@dataclass(frozen=True)
class TopicMessage(Generic[V]):
    """A message received by a topic listener. `sequence` is its place in the topic, from zero."""

    sequence: int
    value: V

    @property
    def cursor(self) -> int:
        """The position after this message, to pass to `add_message_listener` or `subscribe`."""
        return self.sequence + 1


class _Publications:
    """One publication at a time, in the order of the calls. The number of messages is bounded."""

    MAX_PENDING = 1024

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._worker = ThreadPoolExecutor(1, "legio-topic")
        self._pending = 0

    def submit(self, weight: int, call: Callable[[], int]) -> Future[int]:
        with self._lock:
            if self._pending and self._pending + weight > self.MAX_PENDING:
                refused: Future[int] = Future()
                refused.set_exception(queue.Full("Too many publications are waiting"))
                return refused
            self._pending += weight
            future = self._worker.submit(call)

        def leave(_: Future[int]) -> None:
            with self._lock:
                self._pending -= weight

        future.add_done_callback(leave)
        return future


@dataclass(frozen=True)
class _View:
    _client: Nuntius


class _Structure(_View):
    _kind: str

    def __init__(self, client: Nuntius, name: str):
        super().__init__(client)
        self._path = f"/structures/{self._kind}/{_name(name)}/"

    def _run(
        self,
        action: str,
        value: str | None = None,
        *,
        wait_millis: int = 0,
        capability: str | None = None,
    ) -> str:
        return self._client._request(
            "GET" if value is None else "POST",
            self._path + action,
            value,
            timeout=self._client._timeout + wait_millis / 1000,
            capability=capability,
        )


def _listen_items(
    client: Nuntius,
    path: str,
    capability: str,
    codec: Codec[V],
    on_event: Callable[[ItemEvent[V]], object],
    include_value: bool,
    on_lost: Callable[[int], object] | None,
    on_end: Callable[[Exception], object] | None,
) -> Registration:
    def lost(count: int) -> None:
        if on_lost is not None:
            on_lost(count)

    def receive(event: Event[str]) -> None:
        if event.kind not in ("ADDED", "REMOVED"):
            lost(event.count)
            return
        text = event.value if event.kind == "ADDED" else event.old_value
        try:
            value = None if text is None else codec.decode(text)
        except Exception:  # noqa: BLE001 - any failure of a codec
            lost(1)
            return
        on_event(ItemEvent(event.kind, value))

    path += f"?format=fields&values={str(include_value).lower()}"
    return _register(client, path, capability, receive, on_end)


def _wait(millis: int) -> int:
    if not 0 <= millis <= 300000:
        raise ValueError("Invalid wait")
    return millis


def _negated(delta: int) -> int:
    """The opposite as a signed 64-bit integer. The smallest one is its own opposite."""
    if not -(2**63) <= delta < 2**63:
        raise ValueError("Expected a signed 64-bit integer")
    return _wrapped(-delta)


def _wrapped(total: int) -> int:
    return (total + 2**63) % 2**64 - 2**63


class Counter(_Structure):
    """A signed 64-bit counter, copied on every member.

    Every value returned is the total of the copy of the contacted server at that moment, never the
    total of the cluster. A change is sent once: when its answer is lost it may have been applied.
    """

    _kind = "counter"

    def __init__(self, client: Nuntius, name: str):
        super().__init__(client, name)
        self._name = name

    def get(self) -> int:
        return int(self._run("get"))

    def add_and_get(self, delta: int) -> int:
        return int(self._run("add", str(delta)))

    def increment_and_get(self) -> int:
        return self.add_and_get(1)

    def decrement_and_get(self) -> int:
        return self.add_and_get(-1)

    def subtract_and_get(self, delta: int) -> int:
        return self.add_and_get(_negated(delta))

    def get_and_add(self, delta: int) -> int:
        """Add in one step, and return the total of the copy just before the change."""
        return _wrapped(self.add_and_get(delta) - delta)

    def get_and_increment(self) -> int:
        return self.get_and_add(1)

    def get_and_decrement(self) -> int:
        return self.get_and_add(-1)

    def get_and_subtract(self, delta: int) -> int:
        return self.get_and_add(_negated(delta))

    def session(self) -> CounterSession:
        """Start a session. It always sees its own changes, and never goes back to an older copy."""
        return CounterSession(self._client, self._name)


class CounterSession(Counter):
    """A counter seen by one user. Each operation includes everything this session saw before.

    When no server within reach can do so, raises StaleReplica and changes nothing. Raises
    UnsupportedCapability if the server lacks COUNTER_SESSION. A change whose answer is lost may have
    been applied: it is not sent again, and later reads may include it or not.
    """

    def __init__(self, client: Nuntius, name: str):
        super().__init__(client, name)
        self._turn = threading.Lock()
        self._seen = ""

    def get(self) -> int:
        return self._observed("sessionGet")

    def add_and_get(self, delta: int) -> int:
        return self._observed(f"sessionAdd?delta={delta}")

    def restart(self) -> None:
        """Forget what this session has seen. The counter keeps its total."""
        with self._turn:
            self._seen = ""

    def _observed(self, action: str) -> int:
        with self._turn:
            path = self._path + action
            answer = _strings(self._client._counter_session(self._name, path, self._seen))
            if len(answer) != 2:
                raise ValueError("Invalid counter response")
            total, self._seen = int(answer[0]), answer[1]
            return total


class StringSet(_Structure, Generic[V]):
    """The local copy of the contacted server. The codec translates the elements."""

    _kind = "set"

    def __init__(self, client: Nuntius, name: str, codec: Codec[V]):
        super().__init__(client, name)
        self._name = name
        self._codec = codec

    def add(self, value: V) -> bool:
        return _boolean(self._run("add", self._codec.encode(value)))

    def remove(self, value: V) -> bool:
        return _boolean(self._run("remove", self._codec.encode(value)))

    def contains(self, value: V) -> bool:
        """Raise UnsupportedCapability if the server lacks SET_CONTAINS."""
        text = self._codec.encode(value)
        return _boolean(self._run("contains", text, capability=SET_CONTAINS))

    def size(self) -> int:
        """Raise UnsupportedCapability if the server lacks SET_SIZE."""
        return int(self._run("size", capability=SET_SIZE))

    def values(self) -> list[V]:
        """Every element, sorted by its text."""
        result = []
        for text in _strings(self._run("list?format=fields")):
            value = self._codec.decode(text)
            if self._codec.encode(value) != text:
                raise ValueError("Non-canonical set element")
            result.append(value)
        return result

    def add_item_listener(
        self,
        on_event: Callable[[ItemEvent[V]], object],
        *,
        include_value: bool = True,
        on_lost: Callable[[int], object] | None = None,
        on_end: Callable[[Exception], object] | None = None,
    ) -> Registration:
        """Call `on_event` for each element that later appears in or leaves the server's copy.

        Callbacks run one at a time on a thread of the registration. `on_lost(count)` tells that
        changes were lost, or may have been (-1 when unknown), also after a reconnection. `on_end`
        receives a final refusal. Raises UnsupportedCapability without SET_ITEM_LISTENER.
        """
        path = f"/events/sets/{_encode(self._name)}"
        return _listen_items(
            self._client,
            path,
            SET_ITEM_LISTENER,
            self._codec,
            on_event,
            include_value,
            on_lost,
            on_end,
        )


class MultiMap(_Structure, Generic[K, V]):
    """Distinct values under each key, in the order they were added.

    Two values are the same when their encoded text is. A key holds at most 10,000 values and
    1 MiB of UTF-8 text. Raise UnsupportedCapability if the server lacks MULTIMAP.
    """

    _kind = "multimap"

    def __init__(self, client: Nuntius, name: str, keys: Codec[K], values: Codec[V]):
        super().__init__(client, name)
        self._name = name
        self._keys = keys
        self._values = values

    def _call(self, action: str, key: K, value: str | None = None, options: str = "") -> str:
        text = self._keys.encode(key)
        _segment(text)
        path = f"{action}/{_encode(text)}{options}"
        return self._run(path, value, capability=MULTIMAP)

    def _decode(self, line: str) -> list[V]:
        result = []
        for text in _strings(line):
            value = self._values.decode(text)
            if self._values.encode(value) != text:
                raise ValueError("Non-canonical value")
            result.append(value)
        return result

    def name(self) -> str:
        return self._name

    def add(self, key: K, value: V) -> bool:
        """False if the key already holds the value. Raises LegioError 409 if the key is full."""
        return _boolean(self._call("add", key, self._values.encode(value)))

    def values(self, key: K) -> list[V]:
        """Every value of the key, oldest first. Empty if it has none."""
        return self._decode(self._call("values", key, options="?format=fields"))

    def count(self, key: K) -> int:
        return int(self._call("count", key))

    def remove(self, key: K, value: V) -> bool:
        """False if the key does not hold the value. The key disappears with its last value."""
        return _boolean(self._call("remove", key, self._values.encode(value)))

    def remove_all(self, key: K) -> list[V]:
        """Remove the key and return the values it held, oldest first."""
        return self._decode(self._call("removeAll", key, "", "?format=fields"))


class _Bounded(_Structure, Generic[V]):
    def __init__(self, client: Nuntius, name: str, capacity: int, codec: Codec[V]):
        super().__init__(client, name)
        if not 1 <= capacity <= 2147483647:
            raise ValueError("Invalid capacity")
        self._capacity = capacity
        self._name = name
        self._options = f"?capacity={capacity}"
        self._codec = codec


class Queue(_Bounded[V]):
    _kind = "queue"

    def offer(self, value: V, wait_millis: int | None = None) -> bool:
        """Add the element. False when the queue is still full after the wait, 300000 ms at most.

        With `wait_millis`, raises UnsupportedCapability if the server lacks QUEUE_OFFER_WAIT.
        """
        text = self._codec.encode(value)
        if wait_millis is None:
            return _boolean(self._run("offer" + self._options, text))
        path = f"offerWait{self._options}&timeoutMillis={_wait(wait_millis)}"
        return _boolean(
            self._run(path, text, wait_millis=wait_millis, capability=QUEUE_OFFER_WAIT)
        )

    def size(self) -> int:
        return int(self._run("size" + self._options))

    def peek(self) -> V | None:
        with self._client._open("GET", self._path + "peek" + self._options) as response:
            return None if response.status == 204 else self._codec.decode(_text(response))

    def poll(self, wait_millis: int = 0) -> V | None:
        """Take the next element, even one that the codec then fails to decode."""
        path = self._path + "poll" + self._options + f"&waitMillis={_wait(wait_millis)}"
        with self._client._open(
            "POST", path, b"", timeout=self._client._timeout + wait_millis / 1000
        ) as response:
            return None if response.status == 204 else self._codec.decode(_text(response))

    def add_item_listener(
        self,
        on_event: Callable[[ItemEvent[V]], object],
        *,
        include_value: bool = True,
        on_lost: Callable[[int], object] | None = None,
        on_end: Callable[[Exception], object] | None = None,
    ) -> Registration:
        """Call `on_event` for each element added or taken later, by anyone, and take nothing.

        Callbacks run one at a time on a thread of the registration. `on_lost(count)` tells that
        changes were lost, or may have been (-1 when unknown), also after a reconnection. `on_end`
        receives a final refusal. Raises UnsupportedCapability without QUEUE_ITEM_LISTENER.
        """
        path = f"/events/queues/{_encode(self._name)}"
        return _listen_items(
            self._client,
            path,
            QUEUE_ITEM_LISTENER,
            self._codec,
            on_event,
            include_value,
            on_lost,
            on_end,
        )


class Topic(_Bounded[V]):
    _kind = "topic"

    def __init__(self, client: Nuntius, name: str, capacity: int, codec: Codec[V]):
        super().__init__(client, name, capacity, codec)
        self._events = f"/events/topics/{_encode(name)}?format=fields&capacity={capacity}"
        self._publications = _Publications()

    def _send(self, text: str) -> int:
        return int(self._run("publish" + self._options, text))

    def _send_all(self, body: str) -> int:
        path = "publishAll" + self._options
        return int(self._run(path, body, capability=TOPIC_PUBLISH_ALL))

    def _encoded(self, messages: Iterable[V]) -> list[str]:
        texts = ["+" + field(self._codec.encode(message)) for message in messages]
        if len(texts) > MAX_ENTRIES:
            raise ValueError("Too many entries")
        return texts

    def publish(self, message: V) -> int:
        return self._send(self._codec.encode(message))

    def publish_all(self, messages: Iterable[V]) -> int:
        """Publish at most 64 messages in order, all or none. Return the first sequence.

        No message gives the next sequence. Raises UnsupportedCapability without TOPIC_PUBLISH_ALL.
        """
        return self._send_all(".".join(self._encoded(messages)))

    def publish_async(self, message: V) -> Future[int]:
        """`publish` without waiting. Publications of this object leave in the order of the calls.

        The future gives the sequence or raises what `publish` would have raised. Beyond 1024
        waiting messages it raises queue.Full, and nothing is sent. A done callback runs on the
        thread that publishes: keep it short and never wait for another publication there.
        """
        text = self._codec.encode(message)
        text.encode()  # an invalid text raises here
        return self._publications.submit(1, lambda: self._send(text))

    def publish_all_async(self, messages: Iterable[V]) -> Future[int]:
        """`publish_all` without waiting, under the rules of `publish_async`."""
        texts = self._encoded(messages)
        body = ".".join(texts)
        return self._publications.submit(max(1, len(texts)), lambda: self._send_all(body))

    def subscribe(self, cursor: int = -1) -> Feed[V]:
        return Feed(self._client, self._events, self._codec, cursor)

    def add_message_listener(
        self,
        on_message: Callable[[TopicMessage[V]], object],
        cursor: int = -1,
        *,
        on_lost: Callable[[int, int], object] | None = None,
        on_end: Callable[[Exception], object] | None = None,
    ) -> Registration:
        """Call `on_message` for each message from `cursor` on, -1 for the oldest retained one.

        Callbacks run one at a time on a thread of the registration. An exception is logged and the
        next message comes. `on_lost(cursor, count)` tells that messages were overwritten before
        their turn, or unreadable (-1 when unknown). `on_end` receives a final refusal of the server.
        """
        if cursor < -1:
            raise ValueError("Invalid cursor")

        def receive(event: Event[str]) -> None:
            count = event.count
            if event.kind == "MESSAGE" and event.value is not None:
                try:
                    message = TopicMessage(event.cursor - 1, self._codec.decode(event.value))
                except Exception:  # noqa: BLE001 - any failure of a codec
                    count = 1
                else:
                    on_message(message)
                    return
            if on_lost is not None:
                on_lost(event.cursor, count)

        return _register(self._client, self._events, None, receive, on_end, cursor)


class SequenceGone(LegioError):
    """Elements from this position on are gone: overwritten, or lost in a failure.

    `oldest` is the oldest sequence kept, 0 for an empty buffer.
    Go on from `resume_at` to accept the gap.
    """

    def __init__(self, status: int, body: bytes, requested: int, oldest: int, resume_at: int):
        super().__init__(status, "sequence_gone", body)
        self.requested = requested
        self.oldest = oldest
        self.resume_at = resume_at


@dataclass(frozen=True)
class Element(Generic[V]):
    sequence: int
    value: V


@dataclass(frozen=True)
class Batch(Generic[V]):
    """Elements in the order of their sequences, and the position to read next."""

    elements: list[Element[V]]
    next: int


@dataclass(frozen=True)
class Bounds:
    """Oldest and newest sequences kept. An empty buffer has a head of 0 and a tail of -1."""

    head: int
    tail: int
    size: int

    def next(self) -> int:
        """Position to read only what is added from now on."""
        return self.tail + 1


class RingBuffer(_Structure, Generic[V]):
    """A bounded circular log. Reading removes nothing: each reader keeps its own position.

    Sequences only grow and never name two elements, but they can jump: read next at `batch.next`.
    The first element added fixes the capacity. Another one raises LegioError 400.
    Without a server that offers RINGBUFFER, calls raise UnsupportedCapability.
    """

    _kind = "ringbuffer"
    OLDEST = -1
    FULL = -1

    def __init__(self, client: Nuntius, name: str, capacity: int, codec: Codec[V]):
        super().__init__(client, name)
        if not 1 <= capacity <= 10000:
            raise ValueError("Invalid capacity")
        self._name = name
        self._capacity = capacity
        self._codec = codec

    def name(self) -> str:
        return self._name

    def capacity(self) -> int:
        return self._capacity

    def _call(
        self, operation: str, options: str, body: str | None = None, wait_millis: int = 0
    ) -> str:
        path = f"{operation}?ringCapacity={self._capacity}{options}"
        return self._run(path, body, wait_millis=wait_millis, capability=RINGBUFFER)

    def add(
        self, element: V, overflow: Literal["OVERWRITE_OLDEST", "REFUSE"] = "OVERWRITE_OLDEST"
    ) -> int:
        """Return the sequence of the element, or FULL when a full buffer refuses it.

        After a network failure the element may have been added: a second call can store it twice.
        """
        mode = {"OVERWRITE_OLDEST": "overwrite", "REFUSE": "refuse"}[overflow]
        return int(self._call("add", f"&overflow={mode}", self._codec.encode(element)))

    def read(self, position: int, limit: int, wait_millis: int | None = None) -> Batch[V]:
        """Read from a sequence, `batch.next`, `bounds().next()`, 0 or OLDEST.

        The batch is empty when nothing has been added there after the wait, 300000 ms at most.
        Raise SequenceGone when elements from this position on are gone.
        """
        if position < -1 or not 1 <= limit <= 10000:
            raise ValueError("Invalid position or limit")
        options = f"&from={position}&max={limit}&format=fields"
        if wait_millis is not None:
            options += f"&timeoutMillis={_wait(wait_millis)}"
        try:
            fields = _strings(self._call("read", options, wait_millis=wait_millis or 0))
        except LegioError as error:
            if error.status != 410:
                raise
            requested, oldest, resume_at = map(int, _strings(error.body.strip()))
            raise SequenceGone(410, error.body.encode(), requested, oldest, resume_at) from None
        if len(fields) % 2 == 0:
            raise ValueError("Invalid ring buffer batch")
        elements = [
            Element(int(sequence), self._codec.decode(text))
            for sequence, text in zip(fields[1::2], fields[2::2], strict=True)
        ]
        return Batch(elements, int(fields[0]))

    def read_one(self, position: int, wait_millis: int | None = None) -> Element[V] | None:
        """The first element from this position on, or None."""
        elements = self.read(position, 1, wait_millis).elements
        return elements[0] if elements else None

    def bounds(self) -> Bounds:
        head, tail, size = _strings(self._call("bounds", "&format=fields"))
        return Bounds(int(head), int(tail), int(size))


@dataclass(frozen=True)
class Page(Generic[V]):
    """Consecutive elements, and the cursor of the following page, None after the last element."""

    elements: list[V]
    next: str | None


class SharedList(_Structure, Generic[V]):
    """An ordered list with duplicates, read and changed by index from 0 to `size() - 1`.

    An index designates an element of the list as it is when the call runs: an insertion or a removal
    by someone else moves the elements after it. The list holds at most 10,000 elements and 1 MiB
    of UTF-8 text.

    An index that the list does not have raises LegioError 416, and a list that is full 409: nothing
    has changed. After a network failure a write may have been done: read the list before a
    second call. Without a server that offers LIST, calls raise UnsupportedCapability.
    """

    _kind = "list"

    def __init__(self, client: Nuntius, name: str, codec: Codec[V]):
        super().__init__(client, name)
        self._name = name
        self._codec = codec

    def _call(self, operation: str, body: str | None = None) -> str:
        return self._run(operation, body, capability=LIST)

    @staticmethod
    def _at(operation: str, index: int) -> str:
        if type(index) is not int or not 0 <= index <= 2147483647:
            raise IndexError("Invalid index")
        return f"{operation}?index={index}"

    def name(self) -> str:
        return self._name

    def add(self, element: V) -> int:
        """Add the element at the end and return its index at this moment."""
        return int(self._call("add", self._codec.encode(element)))

    def insert(self, index: int, element: V) -> None:
        """Insert before the element at this index, or at the end when the index is the size."""
        self._call(self._at("insert", index), self._codec.encode(element))

    def get(self, index: int) -> V:
        return self._codec.decode(self._call(self._at("get", index)))

    def set(self, index: int, element: V) -> V:
        """Replace the element at this index and return the one it was."""
        return self._codec.decode(self._call(self._at("set", index), self._codec.encode(element)))

    def remove(self, index: int) -> V:
        """Remove the element at this index and return it. The following ones move down by one."""
        return self._codec.decode(self._call(self._at("remove", index), ""))

    def size(self) -> int:
        return int(self._call("size"))

    def page(self, cursor: str | None = None, limit: int = 64) -> Page[V]:
        """Read at most `limit` elements, 10,000 at most: from the first one, then from `page.next`.

        LegioError 409 tells that elements have moved since the previous page: start again. A page is
        read in one step, so a limit of 10,000 gives the whole list at one moment.
        """
        if cursor == "" or type(limit) is not int or not 1 <= limit <= 10000:
            raise ValueError("Invalid page")
        path = f"page?limit={limit}&format=fields" + _option("cursor", cursor)
        following, *elements = _fields(self._call(path))
        return Page([self._codec.decode(_required(text)) for text in elements], following)


class Files(_View):
    def __init__(self, client: Nuntius, tree: str):
        super().__init__(client)
        self._tree = tree
        self._base = f"?tree={_name(tree)}&format=fields"

    def _run(self, method: str, action: str, path: str, target: str | None = None) -> str:
        return self._client._request(
            method,
            "/file-ops/"
            + action
            + self._base
            + _option("path", path or None)
            + _option("target", target),
        )

    def directory(self, path: str) -> list[Item]:
        items = []
        for line in self._run("GET", "directory", path).splitlines():
            name, info = line.split(".", 1)
            items.append(Item(_strings(name)[0], FileInfo._read(info)))
        return items

    def list(self, path: str) -> list[str]:
        return _strings(self._run("GET", "ls", path))

    def stat(self, path: str) -> FileInfo:
        return FileInfo._read(self._run("GET", "stat", path))

    def preview(self, path: str) -> Preview:
        return Preview._read(self._run("GET", "cat", path))

    def create_directories(self, path: str) -> None:
        self._run("POST", "mkdir", path)

    def move(self, path: str, target: str) -> None:
        self._run("POST", "mv", path, target)

    def delete(self, path: str) -> None:
        self._run("DELETE", "rm", path)

    def upload(self, path: str, local: str | Path) -> int:
        return self._client._upload(self._tree, path, local)

    def download(self, path: str, local: str | Path) -> int:
        return self._client._download(self._tree, path, local)


def _map_path(name: str, op: str) -> str:
    return f"/map-ops/{_name(name)}/{op}?format=fields"


@dataclass(frozen=True)
class MapHealth:
    name: str
    health: Health


@dataclass(frozen=True)
class Catalog:
    complete: bool
    maps: list[MapHealth]

    @staticmethod
    def _read(line: str) -> Catalog:
        complete, rows = _strings(line)
        items = []
        for row in rows.splitlines():
            name, health = _strings(row)
            items.append(MapHealth(name, Health._read(health)))
        return Catalog(_boolean(complete), items)


@dataclass(frozen=True)
class MapRow:
    key: str
    value: str | None


@dataclass(frozen=True)
class Listing:
    matched: int | None
    offset: int
    limit: int
    more: bool
    columns: str
    rows: list[MapRow]

    @staticmethod
    def _read(line: str) -> Listing:
        matched, offset, limit, more, columns, rows = _fields(line)
        start, size = int(_required(offset)), int(_required(limit))
        if start < 0 or not 1 <= size <= 500 or columns not in ("KEYS", "ENTRIES"):
            raise ValueError("Invalid page")
        items: list[MapRow] = []
        for row in _required(rows).splitlines():
            key, value = _fields(row)
            if (value is None) != (columns == "KEYS") or len(items) >= size:
                raise ValueError("Invalid page row")
            items.append(MapRow(_required(key), value))
        return Listing(
            None if matched is None else int(matched),
            start,
            size,
            _boolean(_required(more)),
            columns,
            items,
        )


class Observation(_View):
    def _get(self, op: str) -> str:
        return self._client._request("GET", "/cluster/observe/" + op)

    def info(self) -> Snapshot:
        return Snapshot._read(self._get("info"))

    def cluster_info(self) -> Snapshot:
        return Snapshot._read(self._get("cluster"))

    def persistence(self) -> Persistence:
        return Persistence._read(self._get("persistence"))

    def maintenance_status(self) -> Maintenance:
        return Maintenance._read(self._get("maintenance"))

    def jvm_info(self, target: Target) -> Jvm:
        return Jvm._read(
            self._get(f"jvm?uuid={_encode(target.uuid)}&generation={target.generation}")
        )

    def map_names(self) -> list[str]:
        return self._client._map_names()

    def maps(self) -> Catalog:
        return Catalog._read(self._client._request("GET", "/api/maps?details=stats&format=fields"))

    def page(
        self,
        name: str,
        kind: Literal["PARTITIONED", "REPLICATED"] = "PARTITIONED",
        columns: Literal["KEYS", "ENTRIES"] = "ENTRIES",
        filter: str = "",
        offset: int = 0,
        limit: int = 50,
    ) -> Listing:
        if kind not in ("PARTITIONED", "REPLICATED") or columns not in ("KEYS", "ENTRIES"):
            raise ValueError("Invalid page options")
        base = "/replicated/" if kind == "REPLICATED" else "/map-ops/"
        op = "/keys" if columns == "KEYS" else "/list"
        query = quote_plus(filter, safe="*").replace("~", "%7E")
        return Listing._read(
            self._client._request(
                "GET",
                base + _name(name) + op + f"?format=fields&offset={offset}&limit={limit}&q={query}",
            )
        )

    def stats(self, name: str) -> Health:
        return Health._read(self._client._request("GET", _map_path(name, "stats")))

    def indexes(self, name: str) -> list[Index]:
        return [
            Index._read(line)
            for line in self._client._request("GET", _map_path(name, "indexes")).splitlines()
        ]

    def route(self, name: str, key: str) -> Route:
        return Route._read(
            self._client._request("GET", _map_path(name, "route") + _option("key", key))
        )


class Administration(_View):
    def set_cluster_state(self, state: Literal["ACTIVE", "FROZEN", "PASSIVE"]) -> None:
        self._client._request("PUT", "/cluster/state?format=text&value=" + _encode(state))

    def set_attribute(self, key: str, value: str) -> None:
        self._client._request(
            "PUT", "/cluster/attribute?format=text&key=" + _encode(key) + "&value=" + _encode(value)
        )

    def accept_data_loss(self) -> None:
        self._client._request("POST", "/cluster/persistence/accept-loss")

    def load_all(self, name: str) -> int:
        return int(self._client._request("POST", _map_path(name, "load"), timeout=3600))

    def change_index(
        self, name: str, path: str, index_type: Literal["HASH", "SORTED"] | None
    ) -> None:
        self._client._request(
            "DELETE" if index_type is None else "PUT",
            _map_path(name, "indexes") + _option("path", path) + _option("type", index_type),
        )

    def deploy(self, id: str, jar: str | Path) -> bool:
        return _boolean(
            self._client._send_file("POST", f"/compute/deploy?id={_encode(id)}&format=fields", jar)
        )

    def backup_maps(self, name: str | None = None) -> Backup:
        return Backup._read(
            self._client._request(
                "POST",
                "/cluster/persistence/backup?format=fields" + _option("name", name),
                timeout=3600,
            )
        )

    def restore_maps(
        self,
        name: str,
        mode: Literal["REQUIRE_PERSISTENCE", "ALLOW_VOLATILE_MAPS"] = "REQUIRE_PERSISTENCE",
    ) -> Backup:
        return Backup._read(
            self._client._request(
                "POST",
                "/cluster/persistence/restore?format=fields&name="
                + _encode(name)
                + _option("mode", mode),
                timeout=3600,
            )
        )

    def _maintenance(self, target: Target, action: str) -> str:
        return self._client._request(
            "GET" if action == "preview" else "PUT",
            "/cluster/maintenance?format=fields"
            + _option("key", f"{target.uuid}@{target.generation}")
            + _option("value", action),
        )

    def preview_maintenance(self, target: Target) -> Plan:
        return Plan._read(self._maintenance(target, "preview"))

    def start_maintenance(self, target: Target) -> Maintenance:
        return Maintenance._read(self._maintenance(target, "start"))

    def resume_member(self, target: Target) -> None:
        self._maintenance(target, "resume")

    def shutdown_after_maintenance(self, target: Target) -> None:
        self._maintenance(target, "stop")


Format = Literal["TEXT", "JSON"]
View = Literal["MEMBERS", "PARTITIONS", "MIGRATIONS", "QUORUM", "METRICS", "STATE"]
MaintenanceAction = Literal["STATUS", "PREVIEW", "START", "RESUME", "STOP", "RESTART"]


def _format(value: Format) -> str:
    if value not in ("TEXT", "JSON"):
        raise ValueError("Invalid document format")
    return value.lower()


@dataclass(frozen=True)
class Progress:
    body: str
    running: bool


class OperatorReports(_View):
    """Detailed operator documents as rendered by the contacted server."""

    def info(self, format: Format = "JSON") -> str:
        return self._client._request(
            "GET", "/info" if _format(format) == "json" else "/info?format=text"
        )

    def cluster(self, view: View, format: Format = "JSON") -> str:
        if view not in ("MEMBERS", "PARTITIONS", "MIGRATIONS", "QUORUM", "METRICS", "STATE"):
            raise ValueError("Invalid cluster view")
        return self._client._request("GET", f"/cluster/{view.lower()}?format={_format(format)}")

    def attribute(self, key: str, format: Format = "JSON") -> str:
        return self._client._request(
            "GET", f"/cluster/attribute?format={_format(format)}&key={_encode(key)}"
        )

    def persistence(self, format: Format = "JSON") -> str:
        return self._client._request("GET", f"/cluster/persistence?format={_format(format)}")

    def maintenance(
        self, target: str | None, action: MaintenanceAction, format: Format = "JSON"
    ) -> str:
        if action not in ("STATUS", "PREVIEW", "START", "RESUME", "STOP", "RESTART"):
            raise ValueError("Invalid maintenance action")
        if action != "STATUS" and not re.fullmatch(r"[^@]+@[0-9]{1,19}", target or ""):
            raise ValueError("Expected uuid@generation")
        value = None if action == "STATUS" else action.lower()
        path = (
            f"/cluster/maintenance?format={_format(format)}"
            + _option("key", target)
            + _option("value", value)
        )
        return self._client._request("GET" if action in ("STATUS", "PREVIEW") else "PUT", path)

    def restart(self, target: str, heap: str, format: Format = "JSON") -> str:
        """Restart a supervised server that is ready to stop, with a Java heap such as "8g"."""
        if not re.fullmatch(r"[^@]+@[0-9]{1,19}", target):
            raise ValueError("Expected uuid@generation")
        return self._client._request(
            "PUT",
            f"/cluster/maintenance?format={_format(format)}"
            + _option("key", target)
            + _option("value", "restart")
            + _option("heap", heap),
        )

    def datasets(self, id: str | None = None, format: Format = "JSON") -> Progress:
        path = f"/api/datasets/jobs?format={_format(format)}" + _option("id", id)
        with self._client._open("GET", path) as response:
            return Progress(_text(response), response.getheader("X-Legio-Job-State") == "RUNNING")

    def outcome(self, id: str, format: Format = "JSON") -> str:
        return self._client._request(
            "GET", f"/api/datasets/outcome?format={_format(format)}&id={_encode(id)}"
        )
