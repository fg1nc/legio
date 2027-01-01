"""Python counterpart of the Java Nuntius client. Operator documents are separate from typed services."""

from __future__ import annotations

import os
import re
import shutil
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import suppress
from http.client import HTTPException
from pathlib import Path
from typing import Any, Generic, cast, overload

from ._http import (
    _HEADER,
    Consistency,
    LegioError,
    StaleReplica,
    UnsupportedCapability,
    _capabilities,
    _check,
    _encode,
    _option,
    _Origin,
    _segment,
    _text,
)
from ._latch import CountDownLatch
from ._maps import MAX_ENTRIES, TEXT, Codec, K, MapEvent, MapPage, V, field, records
from ._objects import DistributedObjects
from ._reference import AtomicReference
from ._v1 import _MAX_IDLE, _TTL, EntryTransport, _idle, _ttl
from .compute import Compute, Coordination, Processor, WorkflowFiles, _record
from .services import (
    COUNTER_SESSION,
    Administration,
    Counter,
    Event,
    Feed,
    Files,
    MultiMap,
    Observation,
    OperatorReports,
    Queue,
    Registration,
    RingBuffer,
    SharedList,
    StringSet,
    Topic,
    _fields,
    _register,
    _required,
    _strings,
)

_UNSET = object()
_LONG = 3600
MAP_PUT_IF_ABSENT_TTL = "map-put-if-absent-ttl/1"
MAP_ENTRY_LISTENER = "map-entry-listener/1"
MAP_SET_TTL = "map-set-ttl/1"
MAP_MAX_IDLE = "map-max-idle/1"
MAP_REMOVE_ALL_PREDICATE = "map-remove-all-predicate/1"
MAP_EXECUTE_ON_ENTRIES = "map-execute-on-entries/1"
REPLICATED_ENTRY_LISTENER = "replicated-entry-listener/1"
MAP_EVICT = "map-evict/1"
MAP_PUT_TRANSIENT = "map-put-transient/1"
MAP_FLUSH = "map-flush/1"
MAP_LOAD_KEYS = "map-load-keys/1"
MAP_FOLLOW = "map-follow/1"
Output = Callable[[str], None]


def _both(ttl_millis: int | None) -> int:
    if ttl_millis is None:
        raise ValueError("max_idle_millis needs ttl_millis")
    return ttl_millis


def _where(where: str) -> str:
    if where.isspace() or not 0 < len(where) <= 4096:
        raise ValueError("Expected a predicate of 1 to 4096 characters")
    return where


class Nuntius(EntryTransport):
    """Access the same server operations as Java Nuntius, using snake_case names."""

    def __init__(
        self,
        url: str | Sequence[str] = "http://127.0.0.1:8080",
        *,
        token: str | None = None,
        timeout: float = 30,
    ):
        super().__init__(url, token=token, timeout=timeout)
        self._feeds: set[Feed[Any] | Registration] = set()
        self._sessions: set[Coordination] = set()

    def close(self) -> None:
        for session in self._sessions.copy():
            with suppress(OSError, LegioError, HTTPException):
                session.close()
        super().close()
        for stream in self._feeds.copy():
            stream.close()

    def capabilities(self) -> frozenset[str]:
        """Optional operations of the server, asked without the token on each call.

        Empty for a server older than the capabilities. Ignore unknown names, from a newer server.
        """
        response = self._ready(self._select(), min(5, self._timeout))
        # A server that is joining or in maintenance answers 503, with its capabilities.
        if response.status not in (200, 503):
            raise LegioError(response.status, "readiness_denied")
        return _capabilities(response)

    def _request(
        self,
        method: str,
        path: str,
        body: str | None = None,
        *,
        consistency: str | None = None,
        timeout: float | None = None,
        capability: str | None = None,
    ) -> str:
        headers = {_HEADER: consistency} if consistency is not None else {}
        data = body.encode() if body is not None else None
        with self._open(
            method, path, data, headers=headers, timeout=timeout, capability=capability
        ) as response:
            # An optional operation has a route of its own: a server that ignores it did nothing.
            if capability is not None and response.status in (404, 405):
                raise UnsupportedCapability(capability)
            return _text(response)

    def _counter_session(self, counter: str, path: str, observation: str) -> str:
        """Ask one ready server after another, until one holds everything the session has seen.

        The others refuse before they change anything, so an addition runs at most once.
        """
        behind: set[_Origin] = set()
        while (owner := self._select_among(COUNTER_SESSION, behind)) is not None:
            with self._open("POST", path, observation.encode(), owner=owner) as response:
                if response.status in (404, 405):
                    raise UnsupportedCapability(COUNTER_SESSION)
                if response.status != 412:
                    return _text(response)
                response.read()
            behind.add(owner)
        raise StaleReplica(counter)

    def _optional(self, method: str, path: str, consistency: str | None = None) -> str | None:
        try:
            return self._request(method, path, consistency=consistency)
        except LegioError as error:
            if error.status == 404:
                return None
            raise

    @overload
    def map(self, name: str, consistency: Consistency | None = None) -> MapView[str, str]: ...
    @overload
    def map(
        self, name: str, consistency: Consistency | None = None, *, keys: Codec[K]
    ) -> MapView[K, str]: ...
    @overload
    def map(
        self, name: str, consistency: Consistency | None = None, *, values: Codec[V]
    ) -> MapView[str, V]: ...
    @overload
    def map(
        self, name: str, consistency: Consistency | None = None, *, keys: Codec[K], values: Codec[V]
    ) -> MapView[K, V]: ...
    def map(
        self,
        name: str,
        consistency: Consistency | None = None,
        *,
        keys: Codec[Any] = TEXT,
        values: Codec[Any] = TEXT,
    ) -> MapView[Any, Any]:
        return MapView(self, name, consistency, keys, values)

    @overload
    def replicated_map(self, name: str) -> ReplicatedMap[str, str]: ...
    @overload
    def replicated_map(self, name: str, *, keys: Codec[K]) -> ReplicatedMap[K, str]: ...
    @overload
    def replicated_map(self, name: str, *, values: Codec[V]) -> ReplicatedMap[str, V]: ...
    @overload
    def replicated_map(
        self, name: str, *, keys: Codec[K], values: Codec[V]
    ) -> ReplicatedMap[K, V]: ...
    def replicated_map(
        self, name: str, *, keys: Codec[Any] = TEXT, values: Codec[Any] = TEXT
    ) -> ReplicatedMap[Any, Any]:
        return ReplicatedMap(self, name, None, keys, values)

    def _map_names(self) -> list[str]:
        with self._open("GET", "/api/maps?format=names", timeout=2) as response:
            if response.status == 404:
                return []
            _check(response)
            if response.headers.get_content_type() != "text/plain" or not response.getheader(
                "Content-Type"
            ):
                return []
            return [
                name
                for name in re.split(r"\r\n?|\n", response.read().decode())
                if name.strip() and not re.search(r"[\x00-\x1f\x7f-\x9f]", name)
            ]

    def reports(self) -> OperatorReports:
        return OperatorReports(self)

    def workflows(self) -> WorkflowFiles:
        """Workflows described in YAML files, for the operator or a client with the workflow right."""
        return WorkflowFiles(self)

    def compute(self) -> Compute:
        return Compute(self)

    def open_session(self, lease_millis: int = 30000) -> Coordination:
        return Coordination(self, lease_millis)

    @overload
    def atomic_reference(self, name: str) -> AtomicReference[str]: ...
    @overload
    def atomic_reference(self, name: str, codec: Codec[V]) -> AtomicReference[V]: ...
    def atomic_reference(self, name: str, codec: Codec[Any] = TEXT) -> AtomicReference[Any]:
        """Raises UnsupportedCapability at the first operation if the server lacks ATOMIC_REFERENCE."""
        return AtomicReference(self, name, codec)

    def count_down_latch(self, name: str) -> CountDownLatch:
        """Raises UnsupportedCapability at the first operation if the server lacks COUNT_DOWN_LATCH."""
        return CountDownLatch(self, name)

    def objects(self) -> DistributedObjects:
        """Raises UnsupportedCapability at the first operation if the server lacks OBJECTS."""
        return DistributedObjects(self)

    def observe(self) -> Observation:
        return Observation(self)

    def admin(self) -> Administration:
        return Administration(self)

    def counter(self, name: str) -> Counter:
        return Counter(self, name)

    @overload
    def crdt_set(self, name: str) -> StringSet[str]: ...
    @overload
    def crdt_set(self, name: str, codec: Codec[V]) -> StringSet[V]: ...
    def crdt_set(self, name: str, codec: Codec[Any] = TEXT) -> StringSet[Any]:
        return StringSet(self, name, codec)

    @overload
    def queue(self, name: str, capacity: int = 2147483647) -> Queue[str]: ...
    @overload
    def queue(self, name: str, capacity: int = 2147483647, *, codec: Codec[V]) -> Queue[V]: ...
    def queue(
        self, name: str, capacity: int = 2147483647, *, codec: Codec[Any] = TEXT
    ) -> Queue[Any]:
        return Queue(self, name, capacity, codec)

    @overload
    def topic(self, name: str, capacity: int) -> Topic[str]: ...
    @overload
    def topic(self, name: str, capacity: int, *, codec: Codec[V]) -> Topic[V]: ...
    def topic(self, name: str, capacity: int, *, codec: Codec[Any] = TEXT) -> Topic[Any]:
        return Topic(self, name, capacity, codec)

    @overload
    def multi_map(self, name: str) -> MultiMap[str, str]: ...
    @overload
    def multi_map(self, name: str, *, keys: Codec[K]) -> MultiMap[K, str]: ...
    @overload
    def multi_map(self, name: str, *, values: Codec[V]) -> MultiMap[str, V]: ...
    @overload
    def multi_map(self, name: str, *, keys: Codec[K], values: Codec[V]) -> MultiMap[K, V]: ...
    def multi_map(
        self, name: str, *, keys: Codec[Any] = TEXT, values: Codec[Any] = TEXT
    ) -> MultiMap[Any, Any]:
        """Several distinct values per key. Its calls need a server that offers MULTIMAP."""
        return MultiMap(self, name, keys, values)

    @overload
    def ring_buffer(self, name: str, capacity: int) -> RingBuffer[str]: ...
    @overload
    def ring_buffer(self, name: str, capacity: int, *, codec: Codec[V]) -> RingBuffer[V]: ...
    def ring_buffer(self, name: str, capacity: int, *, codec: Codec[Any] = TEXT) -> RingBuffer[Any]:
        """A bounded log read by sequence. Its calls need a server that offers RINGBUFFER."""
        return RingBuffer(self, name, capacity, codec)

    def next_id(self) -> str:
        return self._request("GET", "/structures/id")

    def watch(self, name: str, key: str | None = None) -> Feed[str]:
        path = f"/events/maps/{_encode(name)}?format=fields" + _option("key", key)
        return Feed(self, path, TEXT)

    def files(self, tree: str) -> Files:
        return Files(self, tree)

    def file_trees(self) -> list[str]:
        return _strings(self._request("GET", "/file-ops/trees?format=fields"))

    def _send_file(self, method: str, path: str, local: str | Path) -> str:
        with open(local, "rb") as source:
            headers = {"Content-Length": str(os.fstat(source.fileno()).st_size)}
            with self._open(method, path, source, headers=headers, timeout=_LONG) as response:
                return _text(response)

    def _send_files(self, path: str, files: list[str | Path]) -> str:
        """Post the files one after the other, with their sizes in the query."""
        sizes = [os.stat(file).st_size for file in files]

        def content() -> Iterator[bytes]:
            for file in files:
                with open(file, "rb") as source:
                    while block := source.read(65536):
                        yield block

        path += "&sizes=" + ",".join(map(str, sizes))
        headers = {"Content-Length": str(sum(sizes))}
        with self._open("POST", path, content(), headers=headers, timeout=_LONG) as response:
            return _text(response)

    def _send_form(self, path: str, form: str) -> str:
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        with self._open("POST", path, form.encode(), headers=headers, timeout=_LONG) as response:
            return _text(response)

    def _upload(self, tree: str, path: str, local: str | Path) -> int:
        url = f"/file-ops/upload?tree={_encode(tree)}" + _option("path", path)
        return int(self._send_file("PUT", url, local))

    def _download(self, tree: str, path: str, local: str | Path) -> int:
        """Replace the target only after receiving the advertised number of bytes."""
        url = f"/api/files/{_encode(tree)}/download?path={_encode(path)}"
        with self._open("GET", url, timeout=_LONG) as response:
            _check(response, 200)
            length = response.getheader("Content-Length")
            if length is None or not re.fullmatch("[0-9]+", length):
                raise OSError("Missing or invalid Content-Length")
            target = Path(local).absolute()
            with tempfile.TemporaryDirectory(dir=target.parent, prefix=".legio-") as directory:
                temp = Path(directory) / "download"
                with temp.open("wb") as dest:
                    shutil.copyfileobj(response, dest)
                    size = dest.tell()
                if size != int(length):
                    raise OSError(f"Incomplete download: {size} of {length} bytes")
                temp.replace(target)
                return size

    def _follow(
        self,
        path: str,
        output: Output,
        feed: Feed[Any] | Registration,
        capability: str | None = None,
    ) -> None:
        """A feed stays with its server. Each connection of a listener goes to a ready one, that
        offers the capability if there is one."""
        headers = {"Accept": "text/event-stream"}
        if feed.cursor >= 0:
            headers["Last-Event-ID"] = str(feed.cursor)
        owner = self._select(capability)
        connected = False
        streaming = False
        delay = 0.25
        while not self._closed and not feed.stopped.is_set():
            if streaming and isinstance(feed, Registration):
                feed._broken()
            streaming = False
            try:
                if connected and isinstance(feed, Registration):
                    owner = self._select(capability)
                with self._open("GET", path, owner=owner, headers=headers, timeout=10) as response:
                    _check(response, 200)
                    if response.headers.get_content_type() != "text/event-stream":
                        raise ValueError("Expected text/event-stream")
                    feed.ready.set()
                    connected = True
                    streaming = True
                    delay = 0.25
                    cursor = None
                    data: list[str] = []
                    while not self._closed and not feed.stopped.is_set():
                        raw = response.readline()
                        if not raw:
                            break
                        line = raw.decode().rstrip("\r\n")
                        if not line:
                            if data:
                                # Exceptions from user code must not trigger a reconnect.
                                connected = False
                                output("\n".join(data))
                                connected = True
                            if cursor is not None:
                                headers["Last-Event-ID"] = cursor
                            cursor = None
                            data.clear()
                        elif line.startswith("id:"):
                            cursor = line[3:].strip()
                            if not re.fullmatch("[0-9]{1,19}", cursor):
                                raise ValueError("Invalid event cursor")
                        elif line.startswith("data:"):
                            data.append(line[5:].removeprefix(" "))
            except LegioError as error:
                # 429: the server may not have noticed yet that the previous connection is gone.
                if not connected or (error.status // 100 != 5 and error.status != 429):
                    raise
            except (OSError, HTTPException, UnsupportedCapability):
                if not connected:
                    raise
            if not self._closed:
                feed.stopped.wait(delay)
                delay = min(5.0, delay * 2)

    # Last, because the annotations that follow it would take this name for the type.
    @overload
    def list(self, name: str) -> SharedList[str]: ...
    @overload
    def list(self, name: str, codec: Codec[V]) -> SharedList[V]: ...
    def list(self, name: str, codec: Codec[Any] = TEXT) -> SharedList[Any]:
        """An ordered list, read and changed by index. Its calls need a server that offers LIST."""
        return SharedList(self, name, codec)


class _Entries(Generic[K, V]):
    """Shared local codecs and wire operations."""

    _prefix: str
    _events: str
    _listener: str

    def __init__(
        self,
        client: Nuntius,
        name: str,
        consistency: Consistency | None,
        keys: Codec[K],
        values: Codec[V],
    ):
        _segment(name)
        if name.isspace() or name.startswith("__legio"):
            raise ValueError("Reserved map name")
        if consistency not in (None, "ONE", "QUORUM", "ALL", "AVAILABLE"):
            raise ValueError("Unknown consistency level")
        self._client = client
        self._name = name
        self._consistency = consistency
        self._base = self._prefix + _encode(name)
        self._entries = self._base + "/entries/"
        self._keys = keys
        self._values = values

    def name(self) -> str:
        return self._name

    def _key(self, key: K) -> str:
        if key is None:
            raise TypeError("Missing key")
        text = self._keys.encode(key)
        _segment(text)
        return text

    def _value(self, value: V) -> str:
        if value is None:
            raise TypeError("Missing value")
        text = self._values.encode(value)
        if not isinstance(text, str):
            raise TypeError("Expected encoded text")
        return text

    def _decode(self, value: str | None) -> V | None:
        if value is None:
            return None
        result = self._values.decode(value)
        if result is None:
            raise ValueError("Codec returned None")
        return result

    def _operation(
        self,
        method: str,
        path: str,
        body: str | None,
        *,
        scoped: bool = True,
        ttl_millis: int | None = None,
        max_idle_millis: int | None = None,
        capability: str | None = None,
        creates: bool = False,
        timeout: float | None = None,
    ) -> str | None:
        """The reply, or None if `creates` and the server answers 201: there was no previous value."""
        level = self._consistency if scoped else None
        headers: dict[str, str] = {_HEADER: level} if level else {}
        if ttl_millis is not None:
            headers[_TTL] = _ttl(ttl_millis)
        if max_idle_millis is not None:
            headers[_MAX_IDLE] = _idle(max_idle_millis)
        data = body.encode() if body is not None else None
        with self._client._open(
            method,
            self._base + "/" + path,
            data,
            headers=headers,
            timeout=timeout,
            capability=capability,
        ) as response:
            # An optional operation has a route of its own: a server that ignores it did nothing.
            if capability is not None and response.status in (404, 405):
                raise UnsupportedCapability(capability)
            created = creates and response.status == 201
            if not created:
                _check(response, 200)
            if level and response.getheader(_HEADER) != level:
                raise LegioError(response.status, "consistency_not_confirmed")
            return None if created else _text(response)

    def _flag(
        self,
        action: str,
        key: K,
        value: str | None = None,
        ttl_millis: int | None = None,
        capability: str | None = None,
        max_idle_millis: int | None = None,
    ) -> bool:
        method = "GET" if action == "contains" else "PUT"
        path = action + "/" + _encode(self._key(key))
        result = self._operation(
            method,
            path,
            value,
            ttl_millis=ttl_millis,
            max_idle_millis=max_idle_millis,
            capability=capability,
        )
        if result not in ("true", "false"):
            raise ValueError(f"Expected a boolean for {action}")
        return result == "true"

    def contains_key(self, key: K) -> bool:
        return self._flag("contains", key)

    def size(self) -> int:
        return int(self._client._request("GET", self._base + "/size"))

    def clear(self) -> None:
        self._client._request("DELETE", self._base + "/clear")

    def add_entry_listener(
        self,
        on_event: Callable[[MapEvent[K, V]], object],
        key: K | None = None,
        *,
        where: str | None = None,
        include_value: bool = True,
        on_lost: Callable[[int, int], object] | None = None,
        on_end: Callable[[Exception], object] | None = None,
    ) -> Registration:
        """Call `on_event` for each later change of the map, of one key, or of what `where` selects.

        `where` is the text of Query. An entry that starts to match is ADDED, one that no longer
        matches is REMOVED. The servers filter: nothing else is sent. Callbacks run one at a time on
        a thread of the registration. `on_lost(partition, count)` tells that changes were lost, or
        may have been (-1 when unknown), also after a reconnection: read the entries again. `on_end`
        receives a final refusal. Raises UnsupportedCapability without MAP_ENTRY_LISTENER, or
        REPLICATED_ENTRY_LISTENER for a replicated map, whose events are those of the local copy of
        the contacted server.
        """
        if key is not None and where is not None:
            raise ValueError("Expected a key or a predicate, not both")
        if where is not None:
            _where(where)

        def lost(partition: int, count: int) -> None:
            if on_lost is not None:
                on_lost(partition, count)

        def receive(event: Event[str]) -> None:
            if event.kind not in ("ADDED", "UPDATED", "REMOVED", "EXPIRED", "EVICTED"):
                lost(event.partition, event.count)
                return
            try:
                if event.key is None:
                    raise ValueError("Missing key")
                change = MapEvent(
                    event.kind,
                    self._keys.decode(event.key),
                    self._decode(event.old_value),
                    self._decode(event.value),
                )
            except Exception:  # noqa: BLE001 - any failure of a codec
                lost(-1, 1)
                return
            on_event(change)

        path = f"/events/{self._events}/{_encode(self._name)}?format=fields&values={str(include_value).lower()}"
        path += _option("key", None if key is None else self._key(key)) + _option("where", where)
        return _register(self._client, path, self._listener, receive, on_end)


class ReplicatedMap(_Entries[K, V]):
    """Local replica of the contacted member, with asynchronous propagation."""

    _prefix = "/replicated/"
    _events = "replicated"
    _listener = REPLICATED_ENTRY_LISTENER

    def get(self, key: K) -> V | None:
        return self._decode(self._client._optional("GET", self._entries + _encode(self._key(key))))

    def put(self, key: K, value: V) -> V | None:
        encoded, text = self._key(key), self._value(value)
        with self._client._open("PUT", self._entries + _encode(encoded), text.encode()) as response:
            if response.status == 201:
                return None
            _check(response, 200)
            return self._decode(_text(response))

    def remove(self, key: K) -> V | None:
        return self._decode(
            self._client._optional("DELETE", self._entries + _encode(self._key(key)))
        )


class MapView(_Entries[K, V]):
    """Partitioned map supporting conditional writes, batches and cursor pages."""

    _prefix = "/map-ops/"
    _events = "entries"
    _listener = MAP_ENTRY_LISTENER

    def get(self, key: K) -> V | None:
        return self._decode(
            self._client._entry("GET", self._name, self._key(key), self._consistency)
        )

    def put(
        self,
        key: K,
        value: V,
        ttl_millis: int | None = None,
        max_idle_millis: int | None = None,
    ) -> V | None:
        """Previous value, or None if absent. The entry expires at the first of the two limits.

        `max_idle_millis` needs `ttl_millis`; 0 disables either limit. Together, they raise
        UnsupportedCapability if the server lacks MAP_MAX_IDLE.
        """
        if max_idle_millis is not None:
            return self._decode(
                self._operation(
                    "PUT",
                    "putMaxIdle/" + _encode(self._key(key)),
                    self._value(value),
                    ttl_millis=_both(ttl_millis),
                    max_idle_millis=max_idle_millis,
                    capability=MAP_MAX_IDLE,
                    creates=True,
                )
            )
        return self._decode(
            self._client._entry(
                "PUT", self._name, self._key(key), self._consistency, self._value(value), ttl_millis
            )
        )

    @overload
    def remove(self, key: K) -> V | None: ...
    @overload
    def remove(self, key: K, expected: V) -> bool: ...
    def remove(self, key: K, expected: object = _UNSET) -> V | bool | None:
        if expected is not _UNSET:
            return self._flag("removeIf", key, self._value(cast(V, expected)))
        return self._decode(
            self._client._entry("DELETE", self._name, self._key(key), self._consistency)
        )

    def put_if_absent(
        self,
        key: K,
        value: V,
        ttl_millis: int | None = None,
        max_idle_millis: int | None = None,
    ) -> bool:
        """True if inserted. An existing value keeps its own lifetime.

        With `ttl_millis`, raises UnsupportedCapability if the server lacks MAP_PUT_IF_ABSENT_TTL.
        `max_idle_millis` needs `ttl_millis`, and the server MAP_MAX_IDLE.
        """
        if max_idle_millis is not None:
            return self._flag(
                "putIfAbsentMaxIdle",
                key,
                self._value(value),
                _both(ttl_millis),
                MAP_MAX_IDLE,
                max_idle_millis,
            )
        if ttl_millis is None:
            return self._flag("putIfAbsent", key, self._value(value))
        return self._flag(
            "putIfAbsentTtl", key, self._value(value), ttl_millis, MAP_PUT_IF_ABSENT_TTL
        )

    def set_ttl(self, key: K, ttl_millis: int) -> bool:
        """Change how long an entry still lives, without sending its value. 0 removes the limit.

        False if the entry is absent or already expired. Raises UnsupportedCapability if the server
        lacks MAP_SET_TTL.
        """
        _ttl(ttl_millis)
        return self._flag("setTtl", key, None, ttl_millis, MAP_SET_TTL)

    def evict(self, key: K) -> bool:
        """Drop an entry from memory and leave the database behind the map as it is.

        A write still waiting to be stored is stored, and the next read loads the key again. Without
        a database, the value is gone. False if the entry was absent. Raises UnsupportedCapability if
        the server lacks MAP_EVICT.
        """
        path = "evict/" + _encode(self._key(key))
        result = self._operation("DELETE", path, None, capability=MAP_EVICT)
        if result not in ("true", "false"):
            raise ValueError("Expected a boolean for evict")
        return result == "true"

    def evict_all(self) -> None:
        """Same for every entry, one EVICTED event each. Needs the operator token, as `clear` does."""
        self._operation(
            "DELETE", "evictAll", None, scoped=False, capability=MAP_EVICT, timeout=_LONG
        )

    def put_transient(self, key: K, value: V, ttl_millis: int | None = None) -> None:
        """Write a value that the database behind the map never sees.

        An earlier write still waiting to be stored is stored all the same. Without `ttl_millis`, the
        map's lifetime applies; 0 disables expiry. Raises UnsupportedCapability if the server lacks
        MAP_PUT_TRANSIENT.
        """
        self._operation(
            "PUT",
            "putTransient/" + _encode(self._key(key)),
            self._value(value),
            ttl_millis=ttl_millis,
            capability=MAP_PUT_TRANSIENT,
        )

    def flush(self) -> None:
        """Store in the database the writes that wait for it. Needs the operator token.

        On return, the database accepted every write that succeeded before the call, or a later value
        of its key. On a LegioError, the writes that were not stored still wait and are tried again.
        Raises UnsupportedCapability if the server lacks MAP_FLUSH.
        """
        self._operation("POST", "flush", None, scoped=False, capability=MAP_FLUSH, timeout=_LONG)

    def load_all(self, keys: Iterable[K], replace_existing: bool) -> int:
        """Read at most 64 keys from the database: those absent, or all with `replace_existing`.

        A value written meanwhile, or still waiting to be stored, is kept. Returns how many of these
        keys the map holds in the end. Raises UnsupportedCapability if the server lacks MAP_LOAD_KEYS.
        """
        if type(replace_existing) is not bool:
            raise TypeError("Expected a bool")
        body = self._records(keys, None)[1]
        path = "loadKeys?replace=" + ("true" if replace_existing else "false")
        return int(
            cast(str, self._operation("POST", path, body, scoped=False, capability=MAP_LOAD_KEYS))
        )

    def replace(self, key: K, value: V, new_value: object = _UNSET) -> bool:
        if new_value is _UNSET:
            return self._flag("replace", key, self._value(value))
        return self._flag(
            "replaceIf",
            key,
            field(self._value(value)) + ":" + field(self._value(cast(V, new_value))),
        )

    def _records(
        self, keys: Iterable[K], values: Mapping[K, V] | None
    ) -> tuple[dict[str, str], str]:
        entries: dict[str, str] = {}
        for key in keys:
            encoded = self._key(key)
            if encoded in entries or len(entries) >= MAX_ENTRIES:
                raise ValueError("Duplicate or excess entry")
            entries[encoded] = self._value(values[key]) if values is not None else ""
        return entries, "\n".join(field(k) + ":" + field(v) for k, v in entries.items())

    def _batch(
        self, action: str, keys: Iterable[K], values: Mapping[K, V] | None = None
    ) -> dict[K, V]:
        entries, body = self._records(keys, values)
        raw = records(cast(str, self._operation("POST", action, body)))
        if not raw.keys() <= entries.keys() or (values is not None and raw):
            raise ValueError("Unexpected batch reply")
        return dict(self._pairs(raw))

    def _pairs(self, raw: dict[str, str]) -> Iterable[tuple[K, V]]:
        for text, value in raw.items():
            key = self._keys.decode(text)
            if self._key(key) != text:
                raise ValueError("Non-canonical key")
            decoded = self._decode(value)
            if decoded is None:
                raise ValueError("Missing value")
            yield key, decoded

    def put_all(self, entries: Mapping[K, V]) -> None:
        self._batch("putAll", entries, entries)

    def get_all(self, keys: Iterable[K]) -> dict[K, V]:
        return self._batch("getAll", keys)

    @overload
    def remove_all(self, keys: Iterable[K]) -> dict[K, V]: ...
    @overload
    def remove_all(self, *, where: str) -> int: ...
    def remove_all(
        self, keys: Iterable[K] | None = None, *, where: str | None = None
    ) -> dict[K, V] | int:
        """Remove some keys and return their values, or count the entries `where` selects.

        `where` is the text of Query, "*" for every entry. The servers find the entries: no key comes
        here. Each removal is atomic, the call is not. A failure may leave a part of it done: calling
        again is safe. Raises UnsupportedCapability if the server lacks MAP_REMOVE_ALL_PREDICATE.
        """
        if (keys is None) == (where is None):
            raise ValueError("Expected keys or a predicate")
        if where is not None:
            return self._matching("removeAllWhere", _where(where), MAP_REMOVE_ALL_PREDICATE)
        return self._batch("removeAll", cast("Iterable[K]", keys))

    def execute_on_entries(self, processor: Processor, where: str) -> int:
        """Apply `processor` to each entry `where` selects, once; returns how many.

        The value of the processor is the stored text, as the codec writes it. The condition holds when
        the entry changes. After a lost reply or an error, a part may be done: nothing is sent again.
        Raises UnsupportedCapability if the server lacks MAP_EXECUTE_ON_ENTRIES.
        """
        body = _record(_where(where), processor._wire())
        return self._matching("executeOnEntries", body, MAP_EXECUTE_ON_ENTRIES)

    def _matching(self, action: str, body: str, capability: str) -> int:
        try:
            reply = self._operation("POST", action, body, capability=capability, timeout=_LONG)
        except LegioError as error:
            # An older server refuses the consistency header before it looks at the operation.
            alone = not self._client._checked
            if error.status == 400 and alone and capability not in self._client.capabilities():
                raise UnsupportedCapability(capability) from error
            raise
        return int(cast(str, reply))

    def page(self, cursor: str | None = None, limit: int = MAX_ENTRIES) -> MapPage[K, V]:
        if cursor == "" or type(limit) is not int or not 1 <= limit <= MAX_ENTRIES:
            raise ValueError("Invalid page")
        path = f"page?limit={limit}"
        reply = cast(str, self._operation("POST", path, cursor or "", scoped=False))
        continuation, body = reply.split("\n", 1)
        return MapPage(tuple(self._pairs(records(body, limit))), continuation or None)

    def follow(
        self,
        where: str,
        *,
        on_entry: Callable[[int, K, V], object],
        on_removed: Callable[[int, K], object],
        on_stale: Callable[[int], object],
        on_loaded: Callable[[int, int], object],
        on_unreadable: Callable[[int], object] | None = None,
        on_end: Callable[[Exception], object] | None = None,
    ) -> Registration:
        """Give the entries that match `where`, the text of Query, then every change of them.

        `on_entry(partition, key, value)` and `on_removed(partition, key)` tell what is true now.
        `on_stale(partition)`, -1 for all, puts what was given of the partition in doubt: its entries
        are given again, until `on_loaded(partition, remaining)`. Then forget what was in doubt and
        was not given again. With no partition `remaining`, everything is known. Every partition
        starts in doubt. `on_unreadable(partition)` counts an entry left out: the predicate or a
        codec failed on it. Calls come one at a time on a thread of the registration. `on_end`
        receives a final refusal. Raises UnsupportedCapability without MAP_FOLLOW.
        """
        _where(where)

        def unreadable(partition: int) -> None:
            if on_unreadable is not None:
                on_unreadable(partition)

        def receive(call: list[str]) -> None:
            kind, partition = call[0], int(call[1])
            if kind == "STALE":
                on_stale(partition)
            elif kind == "LOADED":
                on_loaded(partition, int(call[2]))
            elif kind == "UNREADABLE":
                unreadable(partition)
            else:
                try:
                    key = self._keys.decode(call[2])
                except Exception:  # noqa: BLE001 - any failure of a codec
                    if kind == "ENTRY":
                        unreadable(partition)
                    return
                if kind == "ENTRY":
                    try:
                        value = self._values.decode(call[3])
                    except Exception:  # noqa: BLE001 - any failure of a codec
                        on_removed(partition, key)  # its earlier value is no longer true
                        unreadable(partition)
                        return
                    on_entry(partition, key, value)
                else:
                    on_removed(partition, key)

        path = f"/events/follow/{_encode(self._name)}?format=fields" + _option("where", where)
        return _register(
            self._client, path, MAP_FOLLOW, receive, on_end, read_line=_follow_line, on_broken=on_stale
        )


def _follow_line(line: str) -> list[str]:
    """The name of a call, its partition, then its other arguments."""
    call = [_required(field) for field in _fields(line)]
    if {"ENTRY": 4, "REMOVED": 3, "STALE": 2, "LOADED": 3, "UNREADABLE": 2}.get(call[0]) != len(call):
        raise ValueError("Invalid line in a followed map")
    return call
