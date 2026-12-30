"""Common HTTP transport. Each response owns its connection."""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection
from math import isfinite
from typing import BinaryIO, Literal
from urllib.parse import quote, urlsplit

Consistency = Literal["ONE", "QUORUM", "ALL", "AVAILABLE"]
_HEADER = "X-Legio-Consistency"
_CAPABILITIES = "X-Legio-Capabilities"


class _Unavailable(ConnectionError):
    """No operation has been sent."""


class LegioError(Exception):
    """Unexpected HTTP response. A failed write may already have taken effect."""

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


class Transport:
    """Connect to a Legio HTTP(S) origin. No redirects, retries or shared sockets."""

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

        self._closed = False

    def _select(self, capability: str | None = None) -> _Origin:
        """With several servers, one that offers the capability. A single server refuses by itself."""
        if self._closed:
            raise RuntimeError("Client is closed")
        if not self._checked:
            return self._origins[0]
        start = self._preferred
        incompatible = lacking = False
        last: Exception | None = None
        for offset in range(len(self._origins)):
            index = (start + offset) % len(self._origins)
            origin = self._origins[index]
            http = self._connection(*origin, timeout=min(2, self._timeout))
            try:
                http.request("GET", "/health/ready", headers={"Cache-Control": "no-cache"})
                with http.getresponse() as response:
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
            finally:
                http.close()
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
        http = self._connection(*(owner or self._select(capability)), timeout=timeout or self._timeout)
        try:
            http.request(method, path, body, fields)
            with http.getresponse() as response:
                yield response
        finally:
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
