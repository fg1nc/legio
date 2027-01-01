"""Data-only compute plans and independent CP sessions."""

from __future__ import annotations

import base64
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import field as field_factory
from http.client import HTTPException
from pathlib import Path
from typing import TYPE_CHECKING, Generic, Literal, TypeVar, cast
from urllib.parse import urlencode
from uuid import UUID

from ._http import LegioError, UnsupportedCapability, _encode, _text, _Unavailable
from ._maps import Codec, K, V
from .services import Format, _boolean, _fields, _format, _name, _required, _strings, _View

if TYPE_CHECKING:
    from collections.abc import Callable

    from .nuntius import Nuntius

CP_MAP_WRITES = "cp-map-writes/1"
CP_SEMAPHORE_PERMITS = "cp-semaphore-permits/1"
DURABLE_TASKS = "durable-tasks/1"
SCHEDULE = "schedule/1"
SCHEDULE_RUNS = "schedule-runs/1"
_LONGEST_DELAY = 3650 * 86_400_000

T = TypeVar("T")


def _record(*values: object) -> str:
    return ".".join(
        "~" if v is None else "+" + base64.urlsafe_b64encode(str(v).encode()).decode().rstrip("=")
        for v in values
    )


def _flag(line: str) -> bool:
    return _boolean(_required(_read(line, 1)[0]))


def _not_negative(permits: int) -> int:
    if permits < 0:
        raise ValueError("Expected 0 or more permits")
    return permits


def _read(line: str, size: int) -> list[str | None]:
    values = _fields(line)
    if len(values) != size:
        raise ValueError("Invalid compute record")
    return values


@dataclass(frozen=True)
class Query:
    map: str
    where: str = "*"
    select: list[str] = field_factory(default_factory=list)
    aggregate: Literal["COUNT", "SUM", "AVG", "MIN", "MAX"] | None = None
    field: str | None = None
    group: str | None = None

    def _wire(self) -> str:
        return _record(
            self.map, self.where, _record(*self.select), self.aggregate, self.field, self.group
        )


@dataclass(frozen=True)
class Cell:
    type: Literal["TEXT", "NUMBER", "BOOLEAN", "NULL"]
    value: str | None

    @staticmethod
    def _read(line: str) -> Cell:
        f = _read(line, 2)
        return Cell(cast(Literal["TEXT", "NUMBER", "BOOLEAN", "NULL"], _required(f[0])), f[1])


@dataclass(frozen=True)
class Row:
    values: list[Cell]

    @staticmethod
    def _read(line: str) -> Row:
        f = _read(line, 1)
        return Row([Cell._read(item) for item in _required(f[0]).splitlines()])


@dataclass(frozen=True)
class Table:
    columns: list[str]
    rows: list[Row]
    next: str | None

    @staticmethod
    def _read(line: str) -> Table:
        f = _read(line, 3)
        return Table(
            _strings(_required(f[0])),
            [Row._read(item) for item in _required(f[1]).splitlines()],
            f[2],
        )


@dataclass(frozen=True)
class Description:
    key: str
    value: str
    key_bytes: int
    value_bytes: int
    encrypted: bool
    error: str | None

    @staticmethod
    def _read(line: str) -> Description:
        f = _read(line, 6)
        return Description(
            _required(f[0]),
            _required(f[1]),
            int(_required(f[2])),
            int(_required(f[3])),
            _boolean(_required(f[4])),
            f[5],
        )


@dataclass(frozen=True)
class Descriptions:
    items: list[Description]
    next: str | None

    @staticmethod
    def _read(line: str) -> Descriptions:
        f = _read(line, 2)
        return Descriptions(
            [Description._read(item) for item in _required(f[0]).splitlines()], f[1]
        )


@dataclass(frozen=True)
class Processor:
    mutation: Literal["SET", "APPEND", "REMOVE"]
    value: str | None = None

    def _wire(self) -> str:
        return _record(self.mutation, self.value)


@dataclass(frozen=True)
class Change:
    key: str
    previous: str | None

    @staticmethod
    def _read(line: str) -> Change:
        f = _read(line, 2)
        return Change(_required(f[0]), f[1])


@dataclass(frozen=True)
class Task:
    application: str
    class_name: str

    def _wire(self) -> str:
        return _record(self.application, self.class_name)


@dataclass(frozen=True)
class Destination:
    target: Literal["ANY", "ALL", "MEMBER", "KEY"]
    member: str | None = None
    map: str | None = None
    key: str | None = None

    def _wire(self) -> str:
        return _record(self.target, self.member, self.map, self.key)


@dataclass(frozen=True)
class Answer:
    member: str | None
    value: str | None

    @staticmethod
    def _read(line: str) -> Answer:
        f = _read(line, 2)
        return Answer(f[0], f[1])


@dataclass(frozen=True)
class Application:
    id: str
    classes: int
    bytes: int
    deployed_at: str

    @staticmethod
    def _read(line: str) -> Application:
        f = _read(line, 4)
        return Application(
            _required(f[0]), int(_required(f[1])), int(_required(f[2])), _required(f[3])
        )


class SubmissionUnknown(RuntimeError):
    """Retry the same job ID, task and grants to recover the original receipt."""


class TaskUnknown(RuntimeError):
    """A task may have been cancelled, released or taken. Check its status before retrying."""


@dataclass(frozen=True)
class Receipt:
    id: str
    definition: str
    accepted_at: str
    created: bool

    @staticmethod
    def _read(line: str) -> Receipt:
        f = _read(line, 4)
        return Receipt(_required(f[0]), _required(f[1]), _required(f[2]), _boolean(_required(f[3])))


@dataclass(frozen=True)
class FrozenMap:
    """An immutable copy of a map. A computation reads it under the name of the source map."""

    name: str
    map: str
    entries: int
    digest: str

    @staticmethod
    def _read(line: str) -> FrozenMap:
        f = _read(line, 4)
        return FrozenMap(_required(f[0]), _required(f[1]), int(_required(f[2])), _required(f[3]))


@dataclass(frozen=True)
class DurableRequest:
    """A computation over the indices from start to end, excluded.

    class_name is a Java record found in the frozen code, and parameters gives the text of its
    components. output_map is an empty persistent map dedicated to this batch. The grants name
    cluster members, not HTTP credentials.
    """

    id: str
    class_name: str
    start: int
    end: int
    output_map: str
    code: str
    parameters: dict[str, str] = field_factory(default_factory=dict)
    sources: list[str] = field_factory(default_factory=list)
    readers: list[str] = field_factory(default_factory=list)
    controllers: list[str] = field_factory(default_factory=list)
    retention_millis: int = 86_400_000
    max_packets: int = 4
    max_bytes: int = 4_000_000
    max_packet_bytes: int = 500_000

    def _wire(self) -> str:
        options: list[tuple[str, object]] = [
            ("id", self.id),
            ("class", self.class_name),
            ("from", self.start),
            ("to", self.end),
            ("output", self.output_map),
            ("code", self.code),
        ]
        options += [("param." + name, value) for name, value in sorted(self.parameters.items())]
        options += [("source", source) for source in self.sources]
        if self.readers:
            options.append(("read", ",".join(self.readers)))
        if self.controllers:
            options.append(("control", ",".join(self.controllers)))
        options += [
            ("retain-ms", self.retention_millis),
            ("packets", self.max_packets),
            ("bytes", self.max_bytes),
            ("packet-bytes", self.max_packet_bytes),
        ]
        return urlencode(options)


@dataclass(frozen=True)
class BatchView:
    state: str
    revision: str
    start: int
    end: int
    history: list[str]

    @staticmethod
    def _read(line: str) -> BatchView:
        state, revision, start, end, history = _read(line, 5)
        return BatchView(
            _required(state),
            _required(revision),
            int(_required(start)),
            int(_required(end)),
            _strings(_required(history)),
        )


@dataclass(frozen=True)
class Protection:
    """What keeps the results of the durable batches: disk copies and voters."""

    copies: int
    incomplete: int
    voters: int
    absent: list[str]
    machines: int

    @staticmethod
    def _read(line: str) -> Protection:
        copies, incomplete, voters, absent, machines = map(_required, _read(line, 5))
        return Protection(int(copies), int(incomplete), int(voters), _strings(absent), int(machines))

    @property
    def margin(self) -> Literal["PROTECTED", "NO_MARGIN", "WAITING"]:
        """PROTECTED when one machine can stop, WAITING when too few are left to save results."""
        spare = min(self.voters - len(self.absent) - (self.voters // 2 + 1), self.machines - 2)
        if spare < 0:
            return "WAITING"
        return "NO_MARGIN" if spare == 0 or self.incomplete else "PROTECTED"


@dataclass(frozen=True)
class DurableProgress:
    """Counts are numbers of indices. unsaved and written are -1 when the owner does not answer."""

    id: str
    state: str
    owner: str | None
    attempt: int
    start: int
    end: int
    saved: int
    unsaved: int
    failed: int
    redone: int
    written: int
    saved_at: int
    output: str
    protection: Protection

    @staticmethod
    def _read(line: str) -> DurableProgress:
        id, state, owner, *counts, output, protection = _read(line, 14)
        return DurableProgress(
            _required(id),
            _required(state),
            owner,
            *(int(_required(count)) for count in counts),
            _required(output),
            Protection._read(_required(protection)),
        )


@dataclass(frozen=True)
class BatchRow:
    index: int
    value: str | None
    failure: str | None
    message: str | None


@dataclass(frozen=True)
class JobResult:
    value: str | None
    output_map: str | None
    entries: int

    @staticmethod
    def _read(line: str) -> JobResult:
        value, output_map, entries = _read(line, 3)
        return JobResult(value, output_map, int(_required(entries)))


@dataclass(frozen=True)
class Job:
    id: str
    kind: Literal["JOB", "CRON", "SERVICE"] | None
    cron: str | None
    state: str
    owner: str | None
    attempts: int
    completed_steps: int
    steps: int
    due_millis: int
    error: str | None

    @staticmethod
    def _read(line: str) -> Job:
        f = _read(line, 10)
        return Job(
            _required(f[0]),
            cast(Literal["JOB", "CRON", "SERVICE"] | None, f[1]),
            f[2],
            _required(f[3]),
            f[4],
            int(_required(f[5])),
            int(_required(f[6])),
            int(_required(f[7])),
            int(_required(f[8])),
            f[9],
        )


def _duration(millis: int, least: int) -> str:
    """The text of java.time.Duration."""
    if type(millis) is not int or not least <= millis <= _LONGEST_DELAY:
        raise ValueError(f"Expected {least} to {_LONGEST_DELAY} ms")
    minutes, rest = divmod(millis, 60_000)
    hours, minutes = divmod(minutes, 60)
    text = f"{hours}H" if hours else ""
    text += f"{minutes}M" if minutes else ""
    if rest or not text:
        text += f"{rest // 1000}.{rest % 1000:03d}".rstrip("0").rstrip(".") + "S"
    return "PT" + text


@dataclass(frozen=True)
class Schedule:
    """When the cluster runs a deployed task. Durations are in milliseconds."""

    text: str

    @staticmethod
    def after(delay_millis: int) -> Schedule:
        """One run, once the delay has passed."""
        return Schedule("@once " + _duration(delay_millis, 0))

    @staticmethod
    def cron(expression: str) -> Schedule:
        """A UTC calendar: five or six numeric fields, with optional seconds first."""
        if not expression.strip() or expression.startswith("@"):
            raise ValueError("Expected a cron expression")
        return Schedule(expression)

    @staticmethod
    def fixed_rate(period_millis: int, initial_delay_millis: int = 0) -> Schedule:
        """One run per period, 1 s at least. Missed due times run in order."""
        return Schedule._repeated("@rate", period_millis, initial_delay_millis)

    @staticmethod
    def fixed_delay(delay_millis: int, initial_delay_millis: int = 0) -> Schedule:
        """A pause of 1 s at least between the end of a run and the next one."""
        return Schedule._repeated("@delay", delay_millis, initial_delay_millis)

    @staticmethod
    def _repeated(mode: str, interval: int, initial: int) -> Schedule:
        return Schedule(f"{mode} {_duration(interval, 1000)} {_duration(initial, 0)}")

    def _wire(self) -> str:
        return self.text


@dataclass(frozen=True)
class ScheduledRun:
    """One run of a recurring schedule. ended_millis is zero while it runs."""

    attempt: int
    due_millis: int
    started_millis: int
    ended_millis: int
    member: str
    result: str | None
    result_omitted: bool
    error: str | None

    @staticmethod
    def _read(line: str) -> ScheduledRun:
        f = _read(line, 8)
        return ScheduledRun(
            int(_required(f[0])),
            int(_required(f[1])),
            int(_required(f[2])),
            int(_required(f[3])),
            _required(f[4]),
            f[5],
            _boolean(_required(f[6])),
            f[7],
        )


@dataclass(frozen=True)
class Count:
    id: str
    count: int

    @staticmethod
    def _read(line: str) -> Count:
        f = _read(line, 2)
        return Count(_required(f[0]), int(_required(f[1])))


@dataclass(frozen=True)
class Progress:
    id: str
    action_id: str
    status: str
    done: int
    tasks: int
    error: str | None

    @staticmethod
    def _read(line: str) -> Progress:
        f = _read(line, 6)
        return Progress(
            _required(f[0]),
            _required(f[1]),
            _required(f[2]),
            int(_required(f[3])),
            int(_required(f[4])),
            f[5],
        )


@dataclass(frozen=True)
class Outcome:
    status: str
    result: str | None
    expires_at: str | None
    error: str | None
    output_map: str | None
    external_effects_possible: bool

    @staticmethod
    def _read(line: str) -> Outcome:
        f = _read(line, 6)
        return Outcome(_required(f[0]), f[1], f[2], f[3], f[4], _boolean(_required(f[5])))


@dataclass(frozen=True)
class Pipeline:
    name: str
    source: str
    source_capacity: int
    destination: str
    destination_capacity: int
    prefix: str = ""

    def _wire(self) -> str:
        return _record(
            self.name,
            self.source,
            self.source_capacity,
            self.destination,
            self.destination_capacity,
            self.prefix,
        )


@dataclass(frozen=True)
class Stream:
    id: str
    name: str
    status: str
    error: str | None

    @staticmethod
    def _read(line: str) -> Stream:
        f = _read(line, 4)
        return Stream(_required(f[0]), _required(f[1]), _required(f[2]), f[3])


@dataclass(frozen=True)
class Update:
    map: str
    key: str
    expected: str | None
    value: str | None

    def _wire(self) -> str:
        return _record(self.map, self.key, self.expected, self.value)


class Compute:
    """Cluster operations with fixed plans or references to a deployed class."""

    def __init__(self, client: Nuntius):
        self._client = client

    def _call(self, operation: str, body: str) -> str:
        return self._client._request("POST", "/portable/compute/" + operation, body, timeout=3600)

    def _planned(self, operation: str, body: str, capability: str) -> str:
        path = "/portable/schedule/" + operation
        return self._client._request("POST", path, body, timeout=3600, capability=capability)

    def query(self, plan: Query, cursor: str | None = None, limit: int = 64) -> Table:
        raw = self._call("query", _record(plan._wire(), cursor, limit))
        return Table._read(raw)

    def describe(
        self, map: str, contains: str, cursor: str | None = None, limit: int = 64
    ) -> Descriptions:
        raw = self._call("describe", _record(map, contains, cursor, limit))
        return Descriptions._read(raw)

    def execute_on_key(self, map: str, key: str, processor: Processor) -> Change:
        raw = self._call("execute-on-key", _record(map, key, processor._wire()))
        return Change._read(raw)

    def execute_on_keys(self, map: str, keys: list[str], processor: Processor) -> list[Change]:
        raw = self._call("execute-on-keys", _record(map, _record(*keys), processor._wire()))
        return [Change._read(item) for item in _required(raw).splitlines()]

    def execute_on_entries(self, map: str, processor: Processor) -> list[Change]:
        raw = self._call("execute-on-entries", _record(map, processor._wire()))
        return [Change._read(item) for item in _required(raw).splitlines()]

    def applications(self) -> list[Application]:
        raw = self._call("applications", _record())
        return [Application._read(item) for item in _required(raw).splitlines()]

    def undeploy(self, id: str) -> bool:
        raw = self._call("undeploy", _record(id))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def execute(self, task: Task, destination: Destination) -> list[Answer]:
        raw = self._call("execute", _record(task._wire(), destination._wire()))
        return [Answer._read(item) for item in _required(raw).splitlines()]

    def submit(self, id: str, task: Task) -> bool:
        raw = self._call("submit", _record(id, task._wire()))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def submit_detached(
        self,
        id: str,
        task: Task,
        readers: list[str] | None = None,
        controllers: list[str] | None = None,
        retention_millis: int = 86_400_000,
    ) -> Receipt:
        """Submit a deployed task. The grants name cluster members, not HTTP credentials."""
        body = self._detached(id, task, readers, controllers, retention_millis)
        return self._receipt(id, lambda: self._call("submit-detached", body))

    @staticmethod
    def _detached(
        id: str,
        task: Task,
        readers: list[str] | None,
        controllers: list[str] | None,
        retention_millis: int,
    ) -> str:
        return _record(
            id,
            task._wire(),
            _record(*(readers or [])),
            _record(*(controllers or [])),
            retention_millis,
        )

    @staticmethod
    def _receipt(id: str, submit: Callable[[], str]) -> Receipt:
        """A lost answer does not say whether the job was accepted."""
        message = f"Unknown outcome for {id}. Retry the identical definition with the same ID."
        try:
            receipt = Receipt._read(submit())
            if receipt.id != id:
                raise ValueError("Unexpected receipt ID")
            return receipt
        except LegioError as error:
            if error.status != 504:
                raise
            raise SubmissionUnknown(message) from error
        except _Unavailable:
            raise
        except (OSError, HTTPException, ValueError) as error:
            raise SubmissionUnknown(message) from error

    def submit_task(
        self,
        id: str,
        task: Task,
        readers: list[str] | None = None,
        controllers: list[str] | None = None,
        retention_millis: int = 86_400_000,
    ) -> Receipt:
        """Submit a deployed task and keep its result, 24 hours by default.

        Pick a fresh ID and never recycle it. The grants name cluster members, not HTTP credentials.
        The task calls raise UnsupportedCapability if the server lacks DURABLE_TASKS.
        """
        body = self._detached(id, task, readers, controllers, retention_millis)
        return self._receipt(id, lambda: self._task("submit", body))

    def _task(self, operation: str, body: str) -> str:
        path = "/portable/task/" + operation
        return self._client._request("POST", path, body, timeout=3600, capability=DURABLE_TASKS)

    def _task_change(self, operation: str, id: str, decode: Callable[[str], T]) -> T:
        """A lost answer does not say whether the task changed."""
        message = f"Task {operation} may have succeeded. Check task status before retrying."
        try:
            return decode(self._task(operation, _record(id)))
        except LegioError as error:
            if error.status != 504:
                raise
            raise TaskUnknown(message) from error
        except _Unavailable:
            raise
        except (OSError, HTTPException, ValueError) as error:
            raise TaskUnknown(message) from error

    def task_status(self, id: str) -> Job | None:
        """State and attempts of a task, None for an unknown or released ID."""
        value = _read(self._task("status", _record(id)), 1)[0]
        return Job._read(value) if value is not None else None

    def read_result(self, id: str) -> JobResult:
        """The result of a successful task, left in place. Does not wait for its completion."""
        return JobResult._read(self._task("read", _record(id)))

    def take_result(self, id: str) -> JobResult:
        """The result of a successful task, if this call removed it: no other call gets it too.

        After TaskUnknown it may be gone for good. Prefer read_result, then release_result.
        """
        return self._task_change("take", id, JobResult._read)

    def cancel_task(self, id: str) -> bool:
        """Ask a task to stop, and keep its ID. False if it is unknown or finished."""
        return self._task_change("cancel", id, _flag)

    def release_result(self, id: str) -> bool:
        """Forget a finished task and its result, and free its ID. False if it is unknown."""
        return self._task_change("release", id, _flag)

    def freeze_code(self, jars: list[str | Path]) -> str:
        """Keep the JAR of an application and its dependencies, 64 MiB in all once expanded."""
        if not jars:
            raise ValueError("Expected a JAR")
        raw = self._client._send_files("/batches/code?format=fields", jars)
        return _required(_read(raw, 1)[0])

    def freeze_map(self, map: str, name: str) -> FrozenMap:
        """Copy a map under a final name. Stop its writers first."""
        form = urlencode([("map", map), ("name", name)])
        return FrozenMap._read(self._client._send_form("/batches/freeze?format=fields", form))

    def submit_durable(self, request: DurableRequest) -> Receipt:
        """Accept a batch that survives a full stop. The same request gives the same receipt."""
        form = request._wire()
        return self._receipt(
            request.id, lambda: self._client._send_form("/batches/submit?format=fields", form)
        )

    def schedule(self, id: str, when: str | Schedule, task: Task) -> bool:
        """Run a deployed task on a UTC cron expression, or on a Schedule.

        True if this call registered the task, False if the ID is taken. A Schedule raises
        UnsupportedCapability if the server lacks SCHEDULE.
        """
        if isinstance(when, Schedule):
            raw = self._planned("add", _record(id, when._wire(), task._wire()), SCHEDULE)
        else:
            raw = self._call("schedule", _record(id, when, task._wire()))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def runs(self, id: str) -> list[ScheduledRun]:
        """The last 10 runs of a recurring schedule, oldest first."""
        raw = self._planned("runs", _record(id), SCHEDULE_RUNS)
        return [ScheduledRun._read(item) for item in _required(raw).splitlines()]

    def service(self, id: str, task: Task) -> bool:
        raw = self._call("service", _record(id, task._wire()))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def jobs(self) -> list[Job]:
        raw = self._call("jobs", _record())
        return [Job._read(item) for item in _required(raw).splitlines()]

    def durable_progress(self, id: str) -> DurableProgress | None:
        """What a durable batch has saved and what a stop would cost. None for any other job."""
        value = _read(self._call("durable-progress", _record(id)), 1)[0]
        return DurableProgress._read(value) if value is not None else None

    def batch(self, id: str) -> BatchView:
        return BatchView._read(self._call("batch", _record(id)))

    def batch_page(self, id: str, revision: str, index: int, limit: int) -> list[BatchRow]:
        raw = self._call("batch-page", _record(id, revision, index, limit))
        rows = []
        for line in raw.splitlines():
            key, value, failure, message = _read(line, 4)
            rows.append(BatchRow(int(_required(key)), value, failure, message))
        return rows

    def control_batch(
        self, id: str, revision: str, action: Literal["PAUSE", "RESUME", "CANCEL"]
    ) -> BatchView:
        return BatchView._read(self._call("batch-control", _record(id, revision, action)))

    def job(self, id: str) -> Job | None:
        raw = self._call("job", _record(id))
        value = _read(raw, 1)[0]
        return Job._read(value) if value is not None else None

    def result(self, id: str) -> JobResult:
        return JobResult._read(self._call("result", _record(id)))

    def cancel(self, id: str) -> bool:
        raw = self._call("cancel", _record(id))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def remove_job(self, id: str) -> bool:
        """Forget a job, schedule or service and free the ID for reuse."""
        raw = self._call("remove-job", _record(id))
        return _boolean(_required(_read(raw, 1)[0]))

    def count(self, map: str, action: Literal["COUNT", "DISTINCT"]) -> Count:
        raw = self._call("count", _record(map, action))
        return Count._read(raw)

    def start_dataset(self, map: str, action: Literal["COUNT", "DISTINCT"]) -> str:
        raw = self._call("start-dataset", _record(map, action))
        value = _read(raw, 1)[0]
        return _required(value)

    def datasets(self) -> list[Progress]:
        raw = self._call("datasets", _record())
        return [Progress._read(item) for item in _required(raw).splitlines()]

    def dataset(self, id: str) -> Progress | None:
        raw = self._call("dataset", _record(id))
        value = _read(raw, 1)[0]
        return Progress._read(value) if value is not None else None

    def outcome(self, id: str) -> Outcome | None:
        raw = self._call("outcome", _record(id))
        value = _read(raw, 1)[0]
        return Outcome._read(value) if value is not None else None

    def cancel_dataset(self, id: str) -> bool:
        raw = self._call("cancel-dataset", _record(id))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def start_stream(self, plan: Pipeline) -> Stream:
        raw = self._call("start-stream", _record(plan._wire()))
        return Stream._read(raw)

    def streams(self) -> list[Stream]:
        raw = self._call("streams", _record())
        return [Stream._read(item) for item in _required(raw).splitlines()]

    def stream(self, id: str) -> Stream | None:
        raw = self._call("stream", _record(id))
        value = _read(raw, 1)[0]
        return Stream._read(value) if value is not None else None

    def cancel_stream(self, id: str) -> None:
        self._call("cancel-stream", _record(id))


class SessionMap(Generic[K, V]):
    """Typed view of a CP map in one session. The map_* operations read the same text entries."""

    def __init__(self, session: Coordination, name: str, keys: Codec[K], values: Codec[V]):
        _name(name)
        self._session = session
        self._map = name
        self._keys = keys
        self._values = values

    def _value(self, value: V | None) -> str | None:
        return None if value is None else self._values.encode(value)

    def _decode(self, text: str | None) -> V | None:
        return None if text is None else self._values.decode(text)

    def get(self, key: K) -> V | None:
        return self._decode(self._session.map_get(self._map, self._keys.encode(key)))

    def put(self, key: K, value: V) -> V | None:
        """Return the previous value, or None."""
        return self._decode(
            self._session.map_put(self._map, self._keys.encode(key), self._values.encode(value))
        )

    def remove(self, key: K) -> V | None:
        return self._decode(self._session.map_remove(self._map, self._keys.encode(key)))

    def compare_and_set(self, key: K, expected: V | None, update: V | None) -> bool:
        """Compare the encoded text. None is an absent key, or its removal."""
        return self._session.map_compare_and_set(
            self._map, self._keys.encode(key), self._value(expected), self._value(update)
        )

    def put_if_absent(self, key: K, value: V) -> V | None:
        """Return None if this call created the entry, else the value already there.

        If the answer is lost, read the key before calling again.
        Raises UnsupportedCapability without CP_MAP_WRITES, like set and delete.
        """
        return self._decode(
            self._session.map_put_if_absent(
                self._map, self._keys.encode(key), self._values.encode(value)
            )
        )

    def set(self, key: K, value: V) -> None:
        """Put without the previous value, neither read nor sent back."""
        self._session.map_set(self._map, self._keys.encode(key), self._values.encode(value))

    def delete(self, key: K) -> None:
        """Remove without the previous value, neither read nor sent back."""
        self._session.map_delete(self._map, self._keys.encode(key))

    def size(self) -> int:
        return self._session.map_size(self._map)

    def keys(self) -> list[K]:
        """Every key, sorted by its text."""
        result = []
        for text in self._session.map_keys(self._map):
            key = self._keys.decode(text)
            if self._keys.encode(key) != text:
                raise ValueError("Non-canonical map key")
            result.append(key)
        return result

    def update(self, key: K, expected: V | None, value: V | None) -> Update:
        """One step of Coordination.transact, which can mix several maps."""
        return Update(
            self._map, self._keys.encode(key), self._value(expected), self._value(value)
        )


class SessionLost(RuntimeError):
    """The owner is gone. Discard its fencing tokens."""


class Coordination:
    """One logical CP owner. Call renew during idle periods, and close when done."""

    def __init__(self, client: Nuntius, lease_millis: int):
        if not 1000 <= lease_millis <= 300000:
            raise ValueError("Expected lease of 1 to 300 seconds")
        self._client = client
        self._owner = client._select()
        with client._open(
            "POST", "/portable/cp/open", _record(lease_millis).encode(), owner=self._owner
        ) as response:
            token = _text(response)
        self._ticket = str(UUID(_required(_read(token, 1)[0])))
        client._sessions.add(self)

    def _call(self, operation: str, body: str) -> str:
        return self._send("cp/" + operation, body, 5 if operation == "close" else None)

    def _permits(self, operation: str, body: str) -> str:
        """An optional operation has a route of its own: a server that ignores it did nothing."""
        try:
            return self._send("cp-semaphore/" + operation, body)
        except LegioError as error:
            if error.status in (404, 405):
                raise UnsupportedCapability(CP_SEMAPHORE_PERMITS) from error
            raise

    def _map_write(self, operation: str, body: str) -> str:
        """An optional operation has a route of its own: a server that ignores it did nothing."""
        try:
            return self._send("cp-map/" + operation, body)
        except LegioError as error:
            if error.status in (404, 405):
                raise UnsupportedCapability(CP_MAP_WRITES) from error
            raise

    def _send(self, path: str, body: str, timeout: float | None = None) -> str:
        if not self._ticket:
            raise SessionLost("Closed session")
        try:
            with self._client._open(
                "POST",
                "/portable/" + path,
                body.encode(),
                owner=self._owner,
                headers={"X-Legio-Session": self._ticket},
                timeout=timeout or self._client._timeout + 300,
            ) as response:
                return _text(response)
        except LegioError as error:
            if error.status != 410:
                raise
            self._forget()
            raise SessionLost("Expired session") from error

    def _forget(self) -> None:
        self._ticket = ""
        self._client._sessions.discard(self)

    def close(self) -> None:
        if self._ticket:
            try:
                with suppress(SessionLost):
                    self._call("close", "")
            finally:
                self._forget()

    def __enter__(self) -> Coordination:  # noqa: PYI034 - Python 3.10
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def renew(self) -> None:
        self._call("renew", _record())

    def try_lock(self, name: str, timeout_millis: int = 0) -> int:
        raw = self._call("try-lock", _record(name, timeout_millis))
        value = _read(raw, 1)[0]
        return int(_required(value))

    def unlock(self, name: str) -> None:
        self._call("unlock", _record(name))

    def is_locked(self, name: str) -> bool:
        raw = self._call("is-locked", _record(name))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def init_semaphore(self, name: str, permits: int) -> bool:
        raw = self._call("init-semaphore", _record(name, permits))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def try_acquire(self, name: str, permits: int = 1, timeout_millis: int = 0) -> bool:
        raw = self._call("try-acquire", _record(name, permits, timeout_millis))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def release(self, name: str, permits: int = 1) -> None:
        self._call("release", _record(name, permits))

    def available_permits(self, name: str) -> int:
        """Permits free now. Below 0 after reduce_permits removed more than were free."""
        raw = self._call("available-permits", _record(name))
        value = _read(raw, 1)[0]
        return int(_required(value))

    def drain_permits(self, name: str) -> int:
        """Take every free permit for this session, without waiting, and return how many.

        Takes none while an earlier demand waits. If the answer is lost, close the session to give
        back what it may have taken. Raises UnsupportedCapability without CP_SEMAPHORE_PERMITS.
        """
        return int(_required(_read(self._permits("drain", _record(name)), 1)[0]))

    def increase_permits(self, name: str, permits: int) -> None:
        """Add permits, for any session. The demands that wait and can now go are served at once.

        Error 409 when the total would exceed 2**31 - 1, or before init_semaphore: nothing changed.
        Raises UnsupportedCapability without CP_SEMAPHORE_PERMITS.
        """
        self._permits("increase", _record(name, _not_negative(permits)))

    def reduce_permits(self, name: str, permits: int) -> None:
        """Remove permits, without waiting and without taking any back from their holders.

        When fewer are free, available_permits falls below 0 and the next releases fill the gap.
        Error 409 when the semaphore has fewer permits, free and held together: nothing changed.
        Raises UnsupportedCapability without CP_SEMAPHORE_PERMITS.
        """
        self._permits("reduce", _record(name, _not_negative(permits)))

    def get(self, name: str) -> int:
        raw = self._call("get", _record(name))
        value = _read(raw, 1)[0]
        return int(_required(value))

    def set(self, name: str, value: int) -> None:
        self._call("set", _record(name, value))

    def add_and_get(self, name: str, delta: int) -> int:
        raw = self._call("add-and-get", _record(name, delta))
        value = _read(raw, 1)[0]
        return int(_required(value))

    def get_and_add(self, name: str, delta: int) -> int:
        raw = self._call("get-and-add", _record(name, delta))
        value = _read(raw, 1)[0]
        return int(_required(value))

    def compare_and_set(self, name: str, expected: int, update: int) -> bool:
        raw = self._call("compare-and-set", _record(name, expected, update))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def map_get(self, name: str, key: str) -> str | None:
        raw = self._call("map-get", _record(name, key))
        value = _read(raw, 1)[0]
        return value

    def map_put(self, name: str, key: str, value: str) -> str | None:
        raw = self._call("map-put", _record(name, key, value))
        return _read(raw, 1)[0]

    def map_remove(self, name: str, key: str) -> str | None:
        raw = self._call("map-remove", _record(name, key))
        value = _read(raw, 1)[0]
        return value

    def map_compare_and_set(
        self, name: str, key: str, expected: str | None, update: str | None
    ) -> bool:
        raw = self._call("map-compare-and-set", _record(name, key, expected, update))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))

    def map_put_if_absent(self, name: str, key: str, value: str) -> str | None:
        """Write the value if the key is absent, in one atomic step of the CP group.

        Return None if this call created the entry, else the value already there. If the answer is
        lost, read the key before calling again: it may hold this value already.
        Raises UnsupportedCapability without CP_MAP_WRITES.
        """
        return _read(self._map_write("put-if-absent", _record(name, key, value)), 1)[0]

    def map_set(self, name: str, key: str, value: str) -> None:
        """Put without the previous value. Replaces even a value that is not text.

        Raises UnsupportedCapability without CP_MAP_WRITES.
        """
        self._map_write("set", _record(name, key, value))

    def map_delete(self, name: str, key: str) -> None:
        """Remove without the previous value. Removes even a value that is not text.

        Raises UnsupportedCapability without CP_MAP_WRITES.
        """
        self._map_write("delete", _record(name, key))

    def map_size(self, name: str) -> int:
        raw = self._call("map-size", _record(name))
        value = _read(raw, 1)[0]
        return int(_required(value))

    def map_keys(self, name: str) -> list[str]:
        raw = self._call("map-keys", _record(name))
        return _strings(_required(raw))

    def map(self, name: str, keys: Codec[K], values: Codec[V]) -> SessionMap[K, V]:
        """Typed view of a CP map, valid as long as this session."""
        return SessionMap(self, name, keys, values)

    def transact(self, updates: list[Update]) -> bool:
        raw = self._call("transact", _record("\n".join(change._wire() for change in updates)))
        value = _read(raw, 1)[0]
        return _boolean(_required(value))


class WorkflowFiles(_View):
    """Check, submit and follow workflows described in YAML. The servers read the file."""

    def _send(self, verb: str, text: str, values: dict[str, str] | None, format: Format) -> str:
        form = [("file", text)]
        form += [("param." + name, value) for name, value in sorted((values or {}).items())]
        path = f"/workflows/{verb}?format={_format(format)}"
        return self._client._send_form(path, urlencode(form))

    def check(
        self, text: str, values: dict[str, str] | None = None, format: Format = "JSON"
    ) -> str:
        """Look for what is wrong, without computing. A file to correct raises LegioError 400."""
        return self._send("check", text, values, format)

    def submit(
        self, text: str, values: dict[str, str] | None = None, format: Format = "JSON"
    ) -> str:
        """Submit the workflow. The same file with the same values gives the same receipt."""
        message = "The workflow may have been accepted: send the same file again"
        try:
            return self._send("submit", text, values, format)
        except LegioError as error:
            if error.status != 504:
                raise
            raise SubmissionUnknown(message) from error
        except _Unavailable:
            raise
        except (OSError, HTTPException) as error:
            raise SubmissionUnknown(message) from error

    def status(self, id: str, format: Format = "JSON") -> str:
        """Where a workflow and each of its steps stand, with the reason of a failure."""
        return self._client._request(
            "GET", f"/workflows/status?format={_format(format)}&id={_encode(id)}"
        )
