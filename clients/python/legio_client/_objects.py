"""The inventory of the objects of the cluster, their measures and their destruction."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .compute import _read, _record
from .services import Target, _boolean, _required

if TYPE_CHECKING:
    from .nuntius import Nuntius

OBJECTS = "objects/1"


@dataclass(frozen=True)
class Ref:
    """An object: its type, such as `map`, `queue` or `cp-map`, and its name."""

    type: str
    name: str


@dataclass(frozen=True)
class Inventory:
    """The objects found, by type then by name. `complete` is false when a part of the cluster did not answer."""

    complete: bool
    objects: list[Ref]


@dataclass(frozen=True)
class Statistics:
    """Measures by name, in two groups that must not be added together.

    `cluster` measures the whole object, the same whichever member answers. `local` is what the member
    `observer` alone knows, its copy or what it did since it started.
    """

    object: Ref
    observer: Target
    cluster: dict[str, int]
    local: dict[str, int]


class DistributedObjects:
    """The objects of the cluster, by type and exact name. Needs the operator token."""

    def __init__(self, client: Nuntius):
        self._client = client

    def _call(self, operation: str, *values: str | None) -> str:
        return self._client._request(
            "POST",
            "/portable/object/" + operation,
            _record(*values),
            timeout=max(60, self._client._timeout),
            capability=OBJECTS,
        )

    def list(self, type: str | None = None) -> Inventory:
        """The objects that hold something, of one type or of all of them."""
        head, *lines = self._call("list", type).split("\n")
        objects = [Ref(*map(_required, _read(line, 2))) for line in lines]
        return Inventory(_boolean(_required(_read(head, 1)[0])), objects)

    def statistics(self, type: str, name: str) -> Statistics:
        """The measures of an object, zeros when it holds nothing."""
        head, *lines = self._call("statistics", type, name).split("\n")
        kind, own_name, uuid, generation = map(_required, _read(head, 4))
        groups: dict[str, dict[str, int]] = {"cluster": {}, "local": {}}
        for line in lines:
            group, measure, value = map(_required, _read(line, 3))
            if group in groups:
                groups[group][measure] = int(value)
        return Statistics(
            Ref(kind, own_name), Target(uuid, int(generation)), groups["cluster"], groups["local"]
        )

    def destroy(self, type: str, name: str) -> bool:
        """Destroys the object of exactly this name, for good. True if it held something.

        A LegioError with status 409 means that the object is held or waited for: nothing changed. After
        a connection error, or a status from 500 on whose `code` is not `nothing_changed`, a part of the
        object may be destroyed: call again.
        """
        return _boolean(_required(_read(self._call("destroy", type, name), 1)[0]))
