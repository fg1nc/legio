"""Count down latches kept by the CP members."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._http import LegioError
from .compute import _read, _record
from .services import _boolean, _name, _required, _wait

if TYPE_CHECKING:
    from .nuntius import Nuntius

COUNT_DOWN_LATCH = "count-down-latch/1"


class CountDownLatch:
    """A count shared by the cluster, whose waiters go on once it is zero. Needs the operator token.

    The count is zero until `try_set_count`: set it before anyone waits. A change that fails with a
    connection error or a status from 500 on may have been applied, once, unless the `code` of the
    LegioError is `nothing_changed`. Do not count down again then: it could count for another party.
    """

    def __init__(self, client: Nuntius, name: str):
        _name(name)
        self._client = client
        self._name = name

    def _call(self, operation: str, *values: object, wait_millis: int = 0) -> str:
        return self._client._request(
            "POST",
            "/portable/latch/" + operation,
            _record(self._name, *values),
            timeout=max(60, self._client._timeout) + wait_millis / 1000,
            capability=COUNT_DOWN_LATCH,
        )

    def try_set_count(self, count: int) -> bool:
        """Opens a round of `count`, at least 1. False if one is open, which changes nothing."""
        if not 1 <= count < 2**31:
            raise ValueError("Expected a count from 1 to 2147483647")
        return _boolean(_required(_read(self._call("try-set-count", count), 1)[0]))

    def count_down(self) -> None:
        """Takes 1 from the count of the open round. Does nothing at zero."""
        if self._call("count-down"):
            raise LegioError(200, "invalid_response")

    def get_count(self) -> int:
        """What is left to count, 0 when no round is open."""
        return int(_required(_read(self._call("get-count"), 1)[0]))

    def wait(self, timeout_millis: int) -> bool:
        """Waits for zero, 300000 ms at most. False once the time has passed. `await` in Java."""
        answer = self._call("await", _wait(timeout_millis), wait_millis=timeout_millis)
        return _boolean(_required(_read(answer, 1)[0]))
