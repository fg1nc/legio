"""Common HTTP transport. A connection serves one call at a time, then waits for the next one."""

from __future__ import annotations

import json
import os
import selectors
import time
import weakref
from collections import deque
from collections.abc import Iterator, Sequence, Set
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection
from math import isfinite
from ssl import SSLEOFError, SSLZeroReturnError
from typing import BinaryIO, Literal, TypeVar
from urllib.parse import quote, urlsplit

Consistency = Literal["ONE", "QUORUM", "ALL", "AVAILABLE"]
_HEADER = "X-Legio-Consistency"
_CAPABILITIES = "X-Legio-Capabilities"


class _Unavailable(ConnectionError):
    """No operation has been sent."""


class LegioError(Exception):
    """Unexpected HTTP response.

    A failed write may already have taken effect. Map writes tell it in `code`: after `unavailable`
    nothing was written, after `unknown_outcome` read the entry before writing again.
    """

    def __init__(self, status: int, code: str | None = None, body: bytes = b""):
        self.body = body.decode("utf-8", errors="replace")
        self.status = status
        self.code = code
        super().__init__(f"Legio HTTP {status}" + (f" ({code})" if code else ""))


class UnsupportedCapability(Exception):
    """The server does not know the operation, usually because it is older. Nothing was changed."""

    def __init__(self, capability: str):
        self.capability = capability
        super().__init__(f"The server does not offer {capability}: update it. Nothing was changed")


class StaleReplica(Exception):
    """No server within reach holds everything a counter session has seen. Nothing was changed.

    Try again once the copies have caught up. If the missing changes are gone for good, call
    `restart()` on the session.
    """

    def __init__(self, counter: str):
        self.counter = counter
        super().__init__(
            f"No copy of the counter {counter} within reach holds everything this session has seen."
            " Nothing was changed: try again later, or restart the session"
        )


def _capabilities(response: HTTPResponse) -> frozenset[str]:
    values = response.headers.get_all(_CAPABILITIES, [])
    return frozenset(name.strip() for value in values for name in value.split(",") if name.strip())


def _error_code(body: bytes) -> str | None:
    try:
        data = json.loads(body)
    except (ValueError, RecursionError):
        return None
    if isinstance(data, dict) and isinstance(code := data.get("error"), str):
        return code
    return None


def _segment(text: str) -> str:
    if not isinstance(text, str):
        raise TypeError("Map names and keys must be strings")
    if text in ("", ".", "..") or any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in text):
        raise ValueError("Invalid map name or key")
    return quote(text, safe="")


_Origin = tuple[str, int | None]
_Self = TypeVar("_Self", bound="Transport")
_DROPPED = (ConnectionError, SSLEOFError, SSLZeroReturnError)


class _Idle:
    """Open connections between two calls, without a lock: deque operations are atomic.

    A copy, pickled or not, starts empty. A forked process drops those of its parent.
    """

    PER_SERVER = 8
    # A Legio server closes a connection left idle for 30 s. Stay well below.
    SECONDS = 10

    def __init__(self) -> None:
        self._stacks: dict[_Origin, deque[tuple[HTTPConnection, float, int]]] = {}
        weakref.finalize(self, _Idle._close, self._stacks)

    def __reduce__(self) -> tuple[type[_Idle], tuple[()]]:
        return _Idle, ()

    def take(self, origin: _Origin, timeout: float) -> HTTPConnection | None:
        """The connection used last, unless the server has closed it."""
        stack = self._stacks.get(origin)
        while stack:
            try:
                http, since, pid = stack.pop()
            except IndexError:  # another thread took it
                break
            if pid == os.getpid() and time.monotonic() - since < self.SECONDS and _quiet(http):
                http.timeout = timeout
                http.sock.settimeout(timeout)
                return http
            http.close()
        return None

    def keep(self, origin: _Origin, http: HTTPConnection) -> None:
        stack = self._stacks.setdefault(origin, deque())
        if http.sock is None or len(stack) >= self.PER_SERVER:
            http.close()
        else:
            stack.append((http, time.monotonic(), os.getpid()))

    def clear(self) -> None:
        self._close(self._stacks)

    @staticmethod
    def _close(stacks: dict[_Origin, deque[tuple[HTTPConnection, float, int]]]) -> None:
        for stack in list(stacks.values()):
            while stack:
                try:
                    stack.pop()[0].close()
                except IndexError:
                    break


def _quiet(http: HTTPConnection) -> bool:
    """Nothing to read between two calls. Otherwise the server has closed the connection."""
    with selectors.DefaultSelector() as selector:
        selector.register(http.sock, selectors.EVENT_READ)
        return not selector.select(0)


class Transport:
    """Connect to a Legio HTTP(S) origin, over connections kept open between calls.

    No redirects. Only a GET is sent again, once, when the server had closed the kept connection.
    Several threads may share a client. Close it, or use a with block.
    """

    def __init__(
        self,
        url: str | Sequence[str] = "http://127.0.0.1:8080",
        *,
        token: str | None = None,
        timeout: float = 15,
    ):
        self._checked = not isinstance(url, str)
        urls = (url,) if isinstance(url, str) else tuple(url)
        if not urls:
            raise ValueError("Expected at least one server")
        scheme = urlsplit(urls[0]).scheme
        origins: list[_Origin] = []
        for address in urls:
            base = urlsplit(address)
            if (
                base.scheme not in ("http", "https")
                or base.scheme != scheme
                or not base.hostname
                or base.username is not None
                or base.path not in ("", "/")
                or "?" in address
                or "#" in address
                or base.port == 0
                or any(c.isspace() or ord(c) < 32 for c in address)
            ):
                raise ValueError(
                    "Expected HTTP(S) origins with the same scheme and no credentials or path"
                )
            origins.append((base.hostname, base.port))
        self._origins = tuple(dict.fromkeys(origins))
        self._preferred = 0
        if not isfinite(timeout) or timeout <= 0:
            raise ValueError("Expected a positive timeout in seconds")
        if token is not None and (not token or not token.isascii() or not token.isprintable()):
            raise ValueError("Expected a non-empty printable ASCII token")
        self._connection = HTTPSConnection if scheme == "https" else HTTPConnection
        self._token = token
        self._timeout = timeout
        self._idle = _Idle()
        self._closed = False

    def __enter__(self: _Self) -> _Self:  # noqa: PYI019 - Python 3.10 has no typing.Self
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the kept connections. Later calls raise RuntimeError."""
        self._closed = True
        self._idle.clear()

    def _select(self, capability: str | None = None) -> _Origin:
        """With several servers, one that offers the capability. A single server refuses by itself."""
        origin = self._select_among(capability, frozenset())
        assert origin is not None
        return origin

    def _select_among(self, capability: str | None, excluded: Set[_Origin]) -> _Origin | None:
        """The same among the other servers. None when some are excluded and no other one will do."""
        if self._closed:
            raise RuntimeError("Client is closed")
        if not self._checked:
            return None if excluded else self._origins[0]
        start = self._preferred
        incompatible = lacking = False
        last: Exception | None = None
        for offset in range(len(self._origins)):
            index = (start + offset) % len(self._origins)
            origin = self._origins[index]
            if origin in excluded:
                continue
            try:
                response = self._ready(origin, min(2, self._timeout))
                if response.status in (401, 403):
                    raise LegioError(response.status, "readiness_denied")
                if response.status != 200:
                    last = LegioError(response.status, "not_ready")
                    continue
                if response.getheader("X-Legio-Protocol") != "nuntius/1":
                    incompatible = True
                    continue
                if capability is not None and capability not in _capabilities(response):
                    lacking = True
                    continue
                self._preferred = index
                return origin
            except (OSError, HTTPException) as error:
                last = error
        if excluded:
            return None
        if lacking and capability is not None:
            raise UnsupportedCapability(capability) from last
        if incompatible:
            raise _Unavailable("Incompatible Nuntius protocol, expected nuntius/1") from last
        raise _Unavailable("No ready Legio server") from last

    @contextmanager
    def _open(
        self,
        method: str,
        path: str,
        body: bytes | BinaryIO | Iterator[bytes] | None = None,
        *,
        owner: _Origin | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
        capability: str | None = None,
    ) -> Iterator[HTTPResponse]:
        if self._closed:
            raise RuntimeError("Client is closed")
        fields = dict(headers or {})
        if self._token:
            fields["Authorization"] = f"Bearer {self._token}"
        origin = owner or self._select(capability)
        with self._exchange(origin, method, path, body, fields, timeout or self._timeout) as response:
            yield response

    def _ready(self, origin: _Origin, timeout: float) -> HTTPResponse:
        """The state and capabilities of one server, asked without the token. The body is consumed."""
        fields = {"Cache-Control": "no-cache"}
        with self._exchange(origin, "GET", "/health/ready", None, fields, timeout) as response:
            response.read(4096)
            return response

    @contextmanager
    def _exchange(
        self,
        origin: _Origin,
        method: str,
        path: str,
        body: bytes | BinaryIO | Iterator[bytes] | None,
        fields: dict[str, str],
        timeout: float,
    ) -> Iterator[HTTPResponse]:
        kept = self._idle.take(origin, timeout)
        http = kept or self._connection(*origin, timeout=timeout)
        complete = False
        try:
            try:
                http.request(method, path, body, fields)
                response = http.getresponse()
            except _DROPPED:
                # The server may close a kept connection just as the call leaves. A write may have
                # been applied, so only a read is safe to send again.
                if kept is None or method != "GET":
                    raise
                http.close()
                http = self._connection(*origin, timeout=timeout)
                http.request(method, path, body, fields)
                response = http.getresponse()
            with response:
                try:
                    yield response
                finally:
                    # Bytes left unread would be taken for the next answer.
                    complete = response.isclosed() or response.length == 0
        finally:
            if complete and not self._closed:
                self._idle.keep(origin, http)
                if self._closed:  # closed meanwhile by another thread
                    self._idle.clear()
            else:
                http.close()


def _encode(text: str) -> str:
    if not text:
        raise ValueError("Empty segment")
    # Match Java URLEncoder, with %20 for spaces.
    return quote(text, safe="*").replace("~", "%7E")


def _option(key: str, value: str | None) -> str:
    return "" if value is None else f"&{key}={_encode(value)}"


def _check(response: HTTPResponse, expected: int | None = None) -> None:
    if not (response.status == expected if expected else 200 <= response.status < 300):
        data = response.read(4096) if expected else response.read()
        raise LegioError(response.status, _error_code(data), data)


def _text(response: HTTPResponse) -> str:
    _check(response)
    # Nuntius routes append one newline, unlike the versioned v1 protocol.
    return response.read().decode("utf-8").removesuffix("\n")
