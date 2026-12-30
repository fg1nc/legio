"""Synchronous Legio clients using the Python standard library."""

from ._http import LegioError, UnsupportedCapability
from ._maps import INTEGER, LONG, TEXT, UUID_TEXT, Codec, MapPage
from ._v1 import Legio
from .compute import (
    BatchRow,
    BatchView,
    Destination,
    DurableProgress,
    DurableRequest,
    FrozenMap,
    JobResult,
    Pipeline,
    Processor,
    Protection,
    Query,
    Receipt,
    SessionLost,
    SessionMap,
    SubmissionUnknown,
    Task,
    Update,
)
from .nuntius import MAP_PUT_IF_ABSENT_TTL, MapView, Nuntius, ReplicatedMap
from .services import QUEUE_OFFER_WAIT, SET_CONTAINS, SET_SIZE, Event, Target

__all__ = [
    "INTEGER",
    "LONG",
    "MAP_PUT_IF_ABSENT_TTL",
    "QUEUE_OFFER_WAIT",
    "SET_CONTAINS",
    "SET_SIZE",
    "TEXT",
    "UUID_TEXT",
    "BatchRow",
    "BatchView",
    "Codec",
    "Destination",
    "DurableProgress",
    "DurableRequest",
    "Event",
    "FrozenMap",
    "JobResult",
    "Legio",
    "LegioError",
    "MapPage",
    "MapView",
    "Nuntius",
    "Pipeline",
    "Processor",
    "Protection",
    "Query",
    "Receipt",
    "ReplicatedMap",
    "SessionLost",
    "SessionMap",
    "SubmissionUnknown",
    "Target",
    "Task",
    "UnsupportedCapability",
    "Update",
]
