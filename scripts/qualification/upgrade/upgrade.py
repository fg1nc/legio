"""Move real Legio processes from a published version to the one of this checkout, and back.

    python3 scripts/qualification/upgrade/upgrade.py                  every case, about twenty minutes
    python3 scripts/qualification/upgrade/upgrade.py disk clients     some of them: disk, back, mixed, clients
    python3 scripts/qualification/upgrade/upgrade.py --to 0.10.0      the published JARs instead of the checkout

Needs Java 25 in JAVA_HOME, Python 3.10 or later and the network the first time. See README.md.
Fails if a promise of the documentation is broken.
"""

import argparse
import hashlib
import os
from pathlib import Path
import queue
import random
import shutil
import re
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import urllib.request
import zipfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
NAMES = "ABC"


def run(*command, **options):
    done = subprocess.run([str(part) for part in command], text=True, capture_output=True, **options)
    if done.returncode:
        raise SystemExit(f"{command[0]} failed\n{done.stdout[-4000:]}\n{done.stderr[-4000:]}")
    return done.stdout


def free_ports(count):
    """Free ports of the loopback interface, outside the range the system hands out by itself."""
    found = []
    while len(found) < count:
        port = random.randrange(20_000, 32_000)
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
            except OSError:
                continue
        if port not in found:
            found.append(port)
    return found


def until(what, condition, seconds=90):
    deadline = time.monotonic() + seconds
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() > deadline:
            raise TimeoutError(f"no {what} after {seconds} s")
        time.sleep(0.2)


class Version:
    """The JARs of one version, with the programs of this directory compiled for it."""

    def __init__(self, name, jars, classes, python):
        self.name, self.jars, self.classes, self.python = name, jars, classes, python

    def java(self, main, *arguments):
        path = os.pathsep.join([*map(str, self.classes), f"{self.jars}{os.sep}*"])
        return [
            str(Path(os.environ["JAVA_HOME"], "bin", "java")),
            "-Xmx384m",
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            path,
            main,
            *map(str, arguments),
        ]


class Program:
    """A Java program that answers each line of its input with @@name<TAB>value lines, then @@."""

    running = []

    def __init__(self, command, log, environment=None):
        clean = {k: v for k, v in os.environ.items() if not k.startswith(("LEGIO_", "JAVA_TOOL", "JDK_"))}
        self.log = log.open("a")
        self.process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.log,
            text=True,
            env={**clean, **(environment or {})},
            cwd=log.parent,
        )
        self.answers = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()
        Program.running.append(self)

    def _read(self):
        for line in self.process.stdout:
            if line.startswith("@@"):
                self.answers.put(line[2:].rstrip("\n"))
            else:
                self.log.write(line)
                self.log.flush()
        self.answers.put(None)

    def ask(self, command, seconds=240):
        self.process.stdin.write(command + "\n")
        self.process.stdin.flush()
        answer = {}
        while (line := self.answers.get(timeout=seconds)) != "":
            if line is None:
                raise RuntimeError(f"process gone during '{command}', see {self.log.name}")
            name, _, value = line.partition("\t")
            answer[name] = value
        return answer

    def stop(self):
        if self.process.poll() is None:
            self.process.stdin.write("quit\n")
            self.process.stdin.close()
            self.process.wait(60)
        self._gone()

    def kill(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGKILL)
            self.process.wait()
        self._gone()

    def _gone(self):
        if self in Program.running:
            Program.running.remove(self)


class Cluster:
    """Three members A, B and C, each on its own disk and port, on the version of the moment."""

    def __init__(self, directory, like=None):
        """`like`: a stopped cluster, whose disks, ports and name this one copies."""
        if like:
            shutil.copytree(like.directory, directory, ignore=shutil.ignore_patterns("*.log"))
        else:
            directory.mkdir(parents=True)
        self.directory, self.members, self.last = directory, {}, None
        self.ports = like.ports if like else free_ports(3)
        self.name = like.name if like else "upgrade-" + directory.name

    def start(self, version, names=NAMES):
        for name in names:
            command = version.java(
                "Member",
                name,
                self.directory,
                self.ports[NAMES.index(name)],
                ",".join(f"127.0.0.1:{port}" for port in self.ports),
                self.name,
            )
            self.members[name] = Program(command, self.directory / f"{name}.log")
        return self

    def __getitem__(self, name):
        return self.members[name]

    def settled(self, count=3, seconds=120):
        """Every member sees the others and holds complete copies."""

        def calm():
            for member in self.members.values():
                state = member.ask("state")
                if (state.get("members"), state.get("ready"), state.get("redundancy"), state.get("phase")) != (
                    str(count),
                    "true",
                    "SAFE",
                    "SERVING",
                ):
                    self.last = state
                    return False
            return True

        try:
            until("stable cluster", calm, seconds)
        except TimeoutError as late:
            raise TimeoutError(f"{late}, last state {self.last}") from None
        return self

    def stop(self, names=NAMES):
        for name in names:
            self.members.pop(name).stop()

    def kill(self, names=NAMES):
        for name in names:
            self.members.pop(name).kill()

    def warnings(self, name):
        """The distinct warnings of a member and the exceptions that go with them."""
        text = re.sub(r"\x1b\[[0-9;]*m", "", (self.directory / f"{name}.log").read_text(errors="replace"))
        found = re.findall(
            r"^\S+ \S+ +(?:WARN|ERROR).* - (.*)$|^((?:java|io)\.[\w.$]+(?:Exception|Error).*)$", text, re.M
        )
        return sorted({re.sub(r"\d{3,}", "N", first or second)[:200] for first, second in found} - {"Request failed"})


class Report:
    """What the documentation promises against what the processes did."""

    def __init__(self, path):
        self.path, self.rows, self.broken = path, [], 0

    def check(self, case, promised, kept, observed="as promised"):
        self.broken += not kept
        self._add(case, promised, observed, "ok" if kept else "BROKEN")

    def note(self, case, observed, promised="nothing"):
        self._add(case, promised, observed, "-")

    def _add(self, case, promised, observed, verdict):
        cells = [
            str(cell).replace("|", "\\|").replace("\n", " ")[:1500] for cell in (case, promised, observed, verdict)
        ]
        self.rows.append("| " + " | ".join(cells) + " |")
        print(f"[{cells[3]}] {cells[0]}: {cells[2]}", flush=True)
        self.path.write_text("\n".join(["| Case | Promised | Observed | |", "|---|---|---|---|", *self.rows]) + "\n")


SAME = "same version on every member"
MAPS = ("orders", "offheap-rows", "secret", "texts", "orders where amount > 15000", "orders pages")
STATE = ("sequence", "other", "limits")


def differences(before, after, names=None):
    """What changed among `names`, as text; empty when nothing did."""
    names = names or before
    return "; ".join(f"{n}: {before.get(n)} became {after.get(n)}" for n in names if before.get(n) != after.get(n))


def failures(answers, right=("ok",)):
    """The operations of a probe that did not go well."""
    others = ("acknowledged", "announced", "map after the refusals")
    return {name: answer for name, answer in answers.items() if answer not in right and name not in others}


def pairs(text):
    return dict(item.split("=", 1) for item in text.split())


def brief(problems):
    """The operations that fail, and why the first ones do."""
    if not problems:
        return "every operation right"
    return f"{', '.join(problems)} fail: " + "; ".join(f"{name}: {why[:120]}" for name, why in problems.items())


def fill(cluster):
    """The state every scenario starts from. Returns what the members must read back."""
    a = cluster["A"]
    for command in ("fill", "cp-fill", "volatile-fill"):
        if error := a.ask(command).get("error"):
            raise RuntimeError(f"{command}: {error}")
    time.sleep(1.5)  # the entry with one second to live
    return {**a.ask("digest"), **a.ask("cp-digest")}


HALFWAY = "batch halfway 1000 15"


def halfway(cluster):
    """A durable batch with some of its results saved and more to compute."""
    if error := cluster["A"].ask(HALFWAY).get("error"):
        raise RuntimeError(error)
    return until("saved results", lambda: (s := cluster["A"].ask("batch-status halfway"))["saved"] != "0" and s)


def finished(cluster, name, batch, seconds=120):
    return until(
        f"end of batch {batch}",
        lambda: (
            (status := cluster[name].ask(f"batch-status {batch}"))["state"] in ("SUCCEEDED", "FAILED", "CANCELLED")
            and status
        ),
        seconds,
    )


def disk(old, new, work, report):
    """Every member stops without warning, then starts on the other version."""
    cluster = Cluster(work / "disk").start(old).settled()
    before = fill(cluster)
    cluster["A"].ask("batch finished 60 1")
    done = finished(cluster, "A", "finished")
    backup = cluster.directory / "backup"
    cluster["A"].ask(f"backup {backup}")
    cluster["B"].ask("cp-hold")
    memory = cluster["C"].ask("volatile-digest")
    begun = halfway(cluster)
    cluster.kill()
    control = Cluster(work / "disk-control", cluster)

    # What a stop of every member loses without any change of version.
    control.start(old).settled()
    lost = control["C"].ask("volatile-digest")
    report.note("structures in memory, every member stopped, no upgrade", differences(memory, lost) or "kept", "lost")
    control_finished = control["A"].ask("batch-status finished")
    control_again = control["A"].ask("batch finished 60 1")
    control.stop()

    cluster.start(new).settled()
    report.check(
        "persistent maps: heap, off-heap, encrypted, indexed",
        "kept, no conversion",
        not (d := differences(before, cluster["B"].ask("digest"), MAPS)),
        d or "same entries, index and pages",
    )
    state = cluster["C"].ask("cp-digest")
    report.check(
        "CP longs, maps",
        "log and snapshots open without conversion",
        not (d := differences(before, state, STATE)),
        d or "same values, from a snapshot and the entries after it",
    )
    report.check(
        "CP fencing token",
        "never goes back",
        int(state["next token"]) > int(before["next token"]),
        f"{before['next token']} then {state['next token']}",
    )
    report.check(
        "lock and permits of a member that died with the old version",
        "held until its session expires",
        (state["held"], state["slots"]) == ("true", "2"),
        f"locked {state['held']}, {state['slots']} of 5 permits free",
    )
    freed = until("expiry of the session", lambda: (s := cluster["A"].ask("cp-digest"))["held"] == "false" and s)
    report.check(
        "the same, once the session has expired",
        "released",
        freed["slots"] == "5",
        f"{freed['slots']} of 5 permits free",
    )
    after = cluster["C"].ask("volatile-digest")
    report.check(
        "queues, topics, sets, counters, replicated maps, file names, schedules, applications",
        "in memory: lost by a stop of every member",
        after == lost,
        differences(lost, after) or "exactly what the old version loses",
    )
    kept = cluster["A"].ask("batch-status finished")
    report.check(
        "rows of a finished durable batch",
        "kept",
        kept["rows"] == done["rows"],
        differences(done, kept, ["rows"]) or "kept",
    )
    report.check(
        "status of a finished durable batch",
        "the same as without an upgrade",
        kept["state"] == control_finished["state"],
        f"{kept['state']}, without an upgrade {control_finished['state']}",
    )
    again = cluster["A"].ask("batch finished 60 1")
    report.note("the finished batch, submitted again", again, f"without an upgrade: {control_again}")
    refusal = cluster["A"].ask(HALFWAY)
    stopped = cluster["A"].ask("batch-status halfway")
    report.check(
        "durable batch in progress",
        "refused until the former version finishes it",
        "finish it with the former version" in str(refusal),
        f"{begun['saved']} results saved; {stopped['state']}, {stopped['reason']}; same request: {refusal}",
    )
    report.check(
        "a new durable batch",
        "accepted",
        "error" not in cluster["A"].ask("batch fresh 60 1") and finished(cluster, "A", "fresh")["state"] == "SUCCEEDED",
    )
    report.check(
        "published operations after the upgrade",
        "right",
        not (bad := failures(cluster["C"].ask("probe after"))),
        brief(bad),
    )
    newer = {}
    for command in ("new-lock", "new-semaphore", "new-reference", "new-maps", "new-structures"):
        newer.update(cluster["C"].ask(f"{command} disk"))
    report.note("new operations after the upgrade", newer, "offered")
    before = {**cluster["A"].ask("digest"), **cluster["A"].ask("cp-digest")}
    cluster.stop()
    cluster.start(new).settled()
    again = {**cluster["A"].ask("digest"), **cluster["A"].ask("cp-digest")}
    report.check(
        "another restart, with new objects on the disks",
        "kept",
        not (d := differences(before, again, MAPS + STATE)),
        d or "kept",
    )
    cluster.stop()

    restored = Cluster(work / "disk-restored").start(new).settled()
    restored["A"].ask(f"restore {backup}")
    report.check(
        "backup taken by the old version, restored by the new one",
        "restored",
        not (d := differences(before, restored["B"].ask("digest"), MAPS)),
        d or "same entries",
    )
    restored.stop()


def back(old, new, work, report):
    """From the new version to the old one on the same disks, before and after new objects exist."""
    cluster = Cluster(work / "back").start(old).settled()
    fill(cluster)
    halfway(cluster)
    cluster.kill()
    cluster.start(new).settled()
    before = fill(cluster)
    backup = cluster.directory / "backup"
    cluster["A"].ask(f"backup {backup}")
    cluster.stop()

    plain = Cluster(work / "back-plain", cluster).start(old).settled()
    after = {**plain["B"].ask("digest"), **plain["B"].ask("cp-digest")}
    report.check(
        "back to the old version, no new object written",
        "nothing said in the documentation",
        not (d := differences(before, after, MAPS + STATE)),
        d or "same maps and CP state",
    )
    plain["A"].ask(HALFWAY)
    end = finished(plain, "A", "halfway")
    report.check(
        "the batch in progress before the upgrade, back on the old version",
        "finishes there",
        end["state"] == "SUCCEEDED" and end["rows"].startswith("1000:"),
        f"{end['state']}, {end['rows'].split(':')[0]} rows",
    )
    plain.stop()
    restored = Cluster(work / "back-restored").start(old).settled()
    restored["A"].ask(f"restore {backup}")
    report.note(
        "backup taken by the new version, restored by the old one",
        differences(before, restored["B"].ask("digest"), MAPS) or "same entries",
    )
    restored.stop()

    def answers(trial, name):
        """What the member reads, new objects included when the old API can read them."""
        found = {}
        for command in ("digest", "cp-digest", "permits permits-new", "map results-newer-new"):
            found.update(trial[name].ask(command))
        return found

    for title, commands in {
        "lock inspection": ["new-lock"],
        "semaphore permits": ["new-semaphore"],
        "semaphore permits, then a snapshot": ["new-semaphore", "cp-fill"],
        "atomic reference": ["new-reference"],
        "atomic reference, then a snapshot": ["new-reference", "cp-fill"],
        "atomic reference set to null, then a snapshot": ["new-reference", "new-reference-clear", "cp-fill"],
        "maximum idle time, setTtl, removeAll with a predicate": ["new-maps"],
        "multimap, ring buffer, schedules": ["new-structures"],
    }.items():
        trial = Cluster(work / ("back-" + re.sub(r"\W+", "-", title)), cluster).start(new).settled()
        for command in commands:
            trial["A"].ask(command)
        before = answers(trial, "A")
        trial.stop()
        for log in trial.directory.glob("*.log"):
            log.unlink()
        trial.start(old)
        report.note(f"back to the old version after: {title}", returned(trial, before, answers))
        trial.kill()


def returned(trial, before, answers):
    try:
        trial.settled(seconds=40)
        names = (*MAPS, *STATE, "free permits", "results-newer-new", "error")
        wrong = {name: d for name in NAMES if (d := differences(before, answers(trial, name), names))}
        outcome = f"wrong answers {wrong}" if wrong else "same maps and CP state"
    except (TimeoutError, RuntimeError, OSError, queue.Empty) as failure:
        outcome = f"does not start: {failure}"
    noise = {warning for name in NAMES for warning in trial.warnings(name)}
    return outcome + (f"; logs: {sorted(noise)[:4]}" if noise else "")


def mixed(old, new, work, report):
    """One member after the other. The documentation asks for one version: this tells what happens otherwise."""
    cluster = Cluster(work / "mixed").start(old).settled()
    before = fill(cluster)
    memory = cluster["A"].ask("volatile-digest")

    def probe(member, tag, title):
        answers = cluster[member].ask(f"probe {tag}", 900)
        report.note(title, brief(failures(answers)), SAME)
        report.note(f"{title}: putAll", answers["map putAll"], SAME)
        kept = pairs(answers["acknowledged"])
        for name in NAMES:
            seen = cluster[name].ask(f"check {tag}", 900)
            found = pairs(seen["entries"])
            bad = {key: (value, found.get(key)) for key, value in kept.items() if found.get(key) != value}
            report.check(
                f"{title}: the acknowledged writes of one key, read from {name}",
                "never lost",
                not bad,
                f"{len(kept) - len(bad)} of {len(kept)}" + (f", first {list(bad.items())[0]}" if bad else ""),
            )

    def newer(tag, title):
        answers = {}
        for command in ("new-lock", "new-semaphore", "new-reference", "new-maps", "new-structures"):
            answers.update(cluster["C"].ask(f"{command} {tag}", 900))
        report.note(title, answers, "every member upgraded first")

    def cp(title):
        answers = {name: cluster[name].ask("cp-digest") for name in NAMES}
        wrong = {name: d for name in NAMES if (d := differences(before, answers[name], STATE))}
        report.check(f"CP state {title}", "never wrong", not wrong, wrong or "same on the three members")

    def replace(name, version):
        cluster.stop(name)
        cluster.start(version, name)
        try:
            cluster.settled(seconds=60)
            return "joins without a warning, copies complete"
        except TimeoutError as late:
            return str(late)

    def led_by_b():
        """Restarts the leader of the CP objects, on the version it has, until B leads."""
        for _ in range(20):
            leader = re.search(r"cp-structures=\w+/(.)", cluster["B"].ask("state")["cp"])[1]
            if leader == "B":
                return
            replace(leader, new)
        raise RuntimeError("B never leads")

    # The same restart without another version, to compare the time the structures take.
    replace("C", old)
    took = time.monotonic()
    until("structures on C", lambda: cluster["C"].ask("volatile-digest") == memory)
    took = time.monotonic() - took
    report.note("one member restarted, no upgrade", f"structures in memory complete on it after {took:.0f} s")

    report.note("one new member among old ones", replace("C", new), SAME)
    report.check(
        "persistent maps read from the new member",
        "never wrong",
        not (d := differences(before, cluster["C"].ask("digest"), MAPS)),
        d or "same entries",
    )
    time.sleep(took + 30)
    report.note(
        "structures in memory on the new member",
        differences(memory, cluster["C"].ask("volatile-digest")) or "complete",
        SAME,
    )
    probe("A", "fromold", "operations from an old member, one member upgraded")
    probe("C", "fromnew", "operations from the new member, one member upgraded")
    newer("one", "new operations, one member upgraded")
    cp("with one member upgraded")
    report.note("a second member upgraded", replace("A", new), SAME)
    # The leaders move to the new members: they then send new commands to an old follower.
    replace("B", old)
    report.note("leaders seen by the old member", cluster["B"].ask("state")["cp"], SAME)
    newer("two", "new operations, two members upgraded")
    cp("with two members upgraded")
    permits = cluster["C"].ask("permits permits-two")
    led_by_b()
    report.note(
        "semaphore changed by a new member, read once the old member leads its CP group",
        differences(permits, cluster["B"].ask("permits permits-two")) or "same permits",
        "every member upgraded first",
    )
    cluster["B"].ask("cp-fill")  # the old member writes a snapshot of what it holds
    report.note("the old member after the new operations", cluster.warnings("B") or "no warning", SAME)
    report.note("the old member restarted after the new operations", replace("B", old), SAME)
    cp("after that restart")
    report.note("the last member upgraded", replace("B", new), SAME)
    after = {**cluster["B"].ask("digest"), **cluster["B"].ask("cp-digest")}
    led_by_b()
    report.note(
        "the same semaphore, once that member is upgraded and leads",
        differences(permits, cluster["B"].ask("permits permits-two")) or "same permits",
        "every member upgraded first",
    )
    report.check(
        "persistent maps and CP state after the last member",
        "kept",
        not (d := differences(before, after, MAPS + STATE)),
        d or "same maps and CP state",
    )
    report.note(
        "structures in memory after the last member",
        differences(memory, cluster["B"].ask("volatile-digest")) or "complete",
        SAME,
    )
    report.check(
        "published operations once every member is upgraded",
        "right",
        not (bad := failures(cluster["B"].ask("probe end"))),
        brief(bad),
    )
    newer("end", "new operations once every member is upgraded")
    cluster.stop()


class Servers:
    """Three legio-server processes with the identities they give themselves."""

    def __init__(self, directory):
        directory.mkdir(parents=True)
        self.directory, self.running = directory, []
        ports = free_ports(6)
        self.ports, self.http = ports[:3], ports[3:]
        self.token = secrets.token_hex(16)
        self.urls = ",".join(f"http://127.0.0.1:{port}" for port in self.http)

    def start(self, version):
        for i in range(3):
            command = version.java(
                "io.fginc.legio.server.LegioServer",
                f"--cluster-name=upgrade-{self.ports[0]}",
                "--multicast=false",
                "--bind-address=127.0.0.1",
                "--public-address=127.0.0.1",
                f"--port={self.ports[i]}",
                "--seeds=" + ",".join(f"127.0.0.1:{port}" for port in self.ports),
                f"--http-port={self.http[i]}",
                "--persistent-maps=orders",
                f"--data-dir={self.directory / str(i)}",
                "--cp-members=3",
            )
            self.running.append(Program(command, self.directory / f"server-{i}.log", {"LEGIO_HTTP_TOKEN": self.token}))
        for port in self.http:
            until(f"server on port {port}", lambda port=port: self._ready(port))
        return self

    def _ready(self, port):
        if any(program.process.poll() is not None for program in self.running):
            raise RuntimeError(f"a server stopped, see {self.directory}")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health/ready", timeout=5) as answer:
                return answer.status == 200
        except OSError:
            return False

    def kill(self):
        for program in self.running:
            program.kill()
        self.running = []

    def client(self, command):
        """The answers of a client program that runs once."""
        environment = {k: v for k, v in os.environ.items() if not k.startswith("LEGIO_")}
        done = subprocess.run(
            [str(part) for part in command],
            text=True,
            capture_output=True,
            timeout=600,
            env={**environment, "TOKEN": self.token},
            cwd=self.directory,
        )
        answers = [line[2:].partition("\t") for line in done.stdout.splitlines() if line.startswith("@@")]
        if not answers or answers[-1][0]:
            raise RuntimeError(f"client failed: {done.stdout[-1000:]} {done.stderr[-3000:]}")
        return {name: value for name, _, value in answers[:-1]}


def clients(old, new, work, report):
    """Java and Python clients of both versions against servers of both versions, on the same disks."""
    servers = Servers(work / "clients")
    jar = servers.directory / "app.jar"
    with zipfile.ZipFile(jar, "w") as archive:
        archive.write(old.classes[0] / "app" / "Tick.class", "app/Tick.class")

    def java(client, program, tag):
        return servers.client(client.java(program, servers.urls, tag, servers.directory, jar))

    def python(client, tag, *newer, urls=servers.urls):
        return servers.client(
            [sys.executable, "-B", HERE / "client.py", client.python, urls, tag, servers.directory, jar, *newer]
        )

    written = {}
    for version in (old, new):
        servers.start(version)
        time.sleep(5)  # the CP groups form after the servers are ready
        side = "old" if version is old else "new"
        if version is new:
            report.check(
                "entries and CP state of the old servers, read by a client",
                "kept",
                (d := servers.client(new.java("Kept", servers.urls, "read"))) == written,
                differences(written, d) or "kept",
            )
        for client, age in ((old, "old"), (new, "new")):
            tag = f"{age}-on-{side}"
            promised = "right" if age == side else SAME
            for language, answers in (
                ("Java", java(client, "Client", "j-" + tag)),
                ("Python", python(client, "p-" + tag)),
            ):
                bad = failures(answers)
                case = f"{age} {language} client on {side} servers"
                if age == side or side == "new":
                    report.check(case, promised if age == side else "old clients accepted", not bad, brief(bad))
                else:
                    report.note(case, brief(bad), promised)
        alone = servers.urls.split(",")[0]
        for language, urls in (("Java", servers.urls), ("Java", alone), ("Python", servers.urls), ("Python", alone)):
            tag = f"{side}-{'one' if urls == alone else 'all'}"
            if language == "Java":
                answers = servers.client(new.java("NewerClient", urls, "nj-" + tag, "app-j-new-on-" + side))
            else:
                answers = python(new, "np-" + tag, "newer", urls=urls)
            if untried := [name for name, answer in answers.items() if answer == "not covered"]:
                report.note(
                    f"capabilities the {language} client does not try yet",
                    ", ".join(untried),
                    "to add to this directory",
                )
                answers = {name: answer for name, answer in answers.items() if name not in untried}
            language += " (one URL)" if urls == alone else " (three URLs)"
            if side == "old":
                bad = failures(answers, ("unsupported",))
                report.check(
                    f"new operations, {language} client on old servers",
                    "UnsupportedCapability, nothing changed",
                    not bad,
                    brief(bad)
                    if bad
                    else f"{sum(answer == 'unsupported' for answer in answers.values())} operations refused by name",
                )
            else:
                bad = failures(answers)
                report.check(f"new operations, {language} client on new servers", "right", not bad, brief(bad))
            if side == "old":
                report.check(
                    f"map after these refusals, {language} client",
                    "nothing changed",
                    "absent" not in (left := answers["map after the refusals"]) and "idle" not in left,
                    left,
                )
        if version is old:
            written = servers.client(old.java("Kept", servers.urls, "write"))
        servers.kill()


def download(version, name, into):
    """A file of the GitHub release, checked against its SHA256SUMS."""
    base = f"https://github.com/fg1nc/legio/releases/download/v{version}/"
    if not (into / name).is_file():
        with urllib.request.urlopen(base + "SHA256SUMS", timeout=60) as sums:
            expected = {
                file.lstrip("*"): digest
                for digest, file in (line.split() for line in sums.read().decode().splitlines())
            }
        with urllib.request.urlopen(base + name, timeout=300) as answer:
            data = answer.read()
        if hashlib.sha256(data).hexdigest() != expected[name]:
            raise SystemExit(f"{name}: wrong checksum")
        (into / name).write_bytes(data)
    return into / name


def prepare(version, cache, older=None):
    """The JARs, the Python client and the compiled programs of `version`, or of this checkout when None."""
    name = version or "checkout"
    print(f"preparing {name}", flush=True)
    jars, classes, gradle = (
        cache / f"jars-{name}",
        cache / f"classes-{name}",
        ROOT / ("gradlew.bat" if os.name == "nt" else "gradlew"),
    )
    if version:
        if not jars.is_dir():
            run(
                gradle,
                "-q",
                "-p",
                HERE,
                "--project-cache-dir",
                cache / "gradle",
                "jars",
                f"-PlegioVersion={version}",
                f"-Pinto={jars}",
                cwd=ROOT,
            )
        python = download(version, f"legio_client-{version}-py3-none-any.whl", cache)
    else:
        run(gradle, "-q", "--max-workers=4", ":legio-server:installDist", ":legio-nuntius:jar", cwd=ROOT)
        shutil.rmtree(jars, ignore_errors=True)
        shutil.copytree(ROOT / "legio-server/build/install/legio-server/lib", jars)
        for jar in (ROOT / "legio-nuntius/build/libs").glob("legio-nuntius-*.jar"):
            if not re.search(r"-(sources|javadoc|test-fixtures)\.jar$", jar.name):
                shutil.copy(jar, jars)
        python = ROOT / "clients/python"
    shutil.rmtree(classes, ignore_errors=True)
    classes.mkdir(parents=True)
    # The common programs are compiled once, against the older version: the newer one must still link them.
    sources = (
        ["Newer.java", "NewerClient.java"]
        if older
        else ["Member.java", "Client.java", "Kept.java", *(HERE / "app").glob("*.java")]
    )
    path = os.pathsep.join([f"{jars}{os.sep}*", *(str(folder) for folder in (older.classes if older else []))])
    run(
        Path(os.environ["JAVA_HOME"], "bin", "javac"),
        "-d",
        classes,
        "-cp",
        path,
        *(HERE / source for source in sources),
    )
    return Version(name, jars, [*(older.classes if older else []), classes], python)


def main():
    scenarios = {"disk": disk, "back": back, "mixed": mixed, "clients": clients}
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "scenarios", nargs="*", metavar="scenario", help=", ".join(scenarios) + "; all of them by default"
    )
    parser.add_argument("--from", dest="old", default="0.9.0", help="published version to start from")
    parser.add_argument("--to", dest="new", help="published version to go to, instead of this checkout")
    parser.add_argument(
        "--work",
        type=Path,
        default=ROOT / "build/qualification/upgrade",
        help="directory of the JARs, disks, logs and report",
    )
    options = parser.parse_args()
    if unknown := set(options.scenarios) - set(scenarios):
        parser.error(f"unknown scenario: {', '.join(unknown)}")
    if "JAVA_HOME" not in os.environ:
        parser.error("JAVA_HOME is not set")
    cache = options.work.resolve() / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    old = prepare(options.old, cache)
    new = prepare(options.new, cache, old)
    work = options.work.resolve() / time.strftime("%Y%m%d-%H%M%S")
    work.mkdir()
    report = Report(work / "report.md")
    try:
        for name in options.scenarios or scenarios:
            print(f"== {name}", flush=True)
            try:
                scenarios[name](old, new, work, report)
            except Exception as failure:
                traceback.print_exc()
                report.check(name, "runs to its end", False, repr(failure))
            finally:
                for program in list(Program.running):
                    program.kill()
    finally:
        print(f"{report.broken} broken promises, report in {work / 'report.md'}, disks and logs beside it")
    return 1 if report.broken else 0


if __name__ == "__main__":
    sys.exit(main())
