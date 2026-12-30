"""Atomic references kept by the CP members."""

from __future__ import annotations

from typing import TYPE_CHECKING, Generic

from ._http import LegioError
from ._maps import Codec, V
from .compute import _read, _record
from .services import _boolean, _name, _required

if TYPE_CHECKING:
    from .nuntius import Nuntius

ATOMIC_REFERENCE = "atomic-reference/1"
MAX_REFERENCE_BYTES = 64 * 1024


class AtomicReference(Generic[V]):
    """One value shared by the cluster, `None` until written. Needs the operator token.

    Comparisons use the encoded bytes: all users of a reference must share a deterministic codec.
    A change that fails with a connection error or a status from 500 on may have been applied, once,
    unless the `code` of the LegioError is `nothing_changed`. Read the value before trying again.
    """

    def __init__(self, client: Nuntius, name: str, codec: Codec[V]):
        _name(name)
        self._client = client
        self._name = name
        self._codec = codec

    def _encode(self, value: V | None) -> str | None:
        if value is None:
            return None
        text = self._codec.encode(value)
        if len(text.encode()) > MAX_REFERENCE_BYTES:
            raise ValueError(f"A reference holds at most {MAX_REFERENCE_BYTES} bytes")
        return text

    def _decode(self, answer: str) -> V | None:
        text = _read(answer, 1)[0]
        return None if text is None else self._codec.decode(text)

    def _call(self, operation: str, *values: str | None) -> str:
        return self._client._request(
            "POST",
            "/portable/reference/" + operation,
            _record(self._name, *values),
            timeout=max(60, self._client._timeout),
            capability=ATOMIC_REFERENCE,
        )

    def get(self) -> V | None:
        return self._decode(self._call("get"))

    def set(self, value: V | None) -> None:
        if self._call("set", self._encode(value)):
            raise LegioError(200, "invalid_response")

    def get_and_set(self, value: V | None) -> V | None:
        """Replaces the value and returns the previous one."""
        return self._decode(self._call("get-and-set", self._encode(value)))

    def compare_and_set(self, expected: V | None, update: V | None) -> bool:
        """True if the value was the expected one, now replaced."""
        answer = self._call("compare-and-set", self._encode(expected), self._encode(update))
        return _boolean(_required(_read(answer, 1)[0]))
