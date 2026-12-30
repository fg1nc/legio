"""Portable map codecs and framed fields shared with the Java API."""

from __future__ import annotations

import base64
from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, TypeVar
from uuid import UUID

from ._http import _segment

K = TypeVar("K")
V = TypeVar("V")
MAX_ENTRIES = 64


@dataclass(frozen=True)
class Codec(Generic[V]):
    """Reversible deterministic text encoding. All users of a map must agree on it."""

    encode: Callable[[V], str]
    decode: Callable[[str], V]


def _text(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError("Expected a string")
    return value


def _integer(bits: int) -> Codec[int]:
    def encode(value: int) -> str:
        if type(value) is not int or not -(2 ** (bits - 1)) <= value < 2 ** (bits - 1):
            raise ValueError(f"Expected a signed {bits}-bit integer")
        return str(value)

    def decode(text: str) -> int:
        value = int(text)
        if encode(value) != text:
            raise ValueError("Non-canonical number")
        return value

    return Codec(encode, decode)


def _uuid_text(value: UUID) -> str:
    if not isinstance(value, UUID):
        raise TypeError("Expected a UUID")
    return str(value)


def _uuid(text: str) -> UUID:
    value = UUID(text)
    if str(value) != text:
        raise ValueError("Non-canonical UUID")
    return value


TEXT = Codec(_text, _text)
INTEGER = _integer(32)
LONG = _integer(64)
UUID_TEXT = Codec(_uuid_text, _uuid)


@dataclass(frozen=True)
class MapPage(Generic[K, V]):
    items: tuple[tuple[K, V], ...]
    next: str | None


@dataclass(frozen=True)
class MapEvent(Generic[K, V]):
    """One change of an entry: `kind` is ADDED, UPDATED, REMOVED, EXPIRED or EVICTED."""

    kind: str
    key: K
    old_value: V | None
    value: V | None


def field(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")


def _parse(text: str) -> str:
    result = base64.b64decode(text + "=" * (-len(text) % 4), altchars=b"-_", validate=True).decode()
    if field(result) != text:
        raise ValueError("Non-canonical field")
    return result


def records(body: str, limit: int = MAX_ENTRIES) -> dict[str, str]:
    result: dict[str, str] = {}
    if body:
        for line in body.split("\n", limit):
            left, right = line.split(":", 1)
            key = _parse(left)
            _segment(key)
            if key in result or len(result) >= limit:
                raise ValueError("Duplicate or excess entry")
            result[key] = _parse(right)
    return result
