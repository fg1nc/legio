"""Says whether the main branch of Legio became slower than the last published version, on this machine.

Builds both revisions in a temporary folder, runs the cases of legio-bench/.../Nightly.java on them in turn
(A B B A A B B A ...), and writes a dated folder: summary.md, the results of JMH and the logs.

Usage: python3 scripts/performance/nightly.py [--help]
Exit code: 0 no regression, or nothing new to measure; 10 a regression; 20 not measured, or not well enough
to tell. Any other code is a failure of this script. Needs git and a JDK 25; Python 3.9 or later.
"""

import argparse
import datetime
import fcntl
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time

OK, REGRESSION, NOT_MEASURED = 0, 10, 20

ROOT = Path(__file__).resolve().parents[2]
BENCHMARK = Path("legio-bench/src/jmh/java/io/fginc/legio/bench/Nightly.java")
CASES = ("get", "set", "scan", "compareCopies", "purge")
SIDES = ("base", "candidate")
BUSY = 3  # exit code of Nightly.main when the machine never gets quiet
RUN_MINUTES = 20  # limit of one side of one round, the wait for a quiet machine not included

SLOWER, FASTER, SAME = "slower", "faster", "no difference"
UNDECIDED, NOT_COMPARED = "no decision", "not compared"


class NotMeasured(Exception):
    """Why there is nothing to compare."""


def order(rounds):
    """Which side each run measures. Every other round is reversed: a drift of the machine weighs on both."""
    return [side for i in range(rounds) for side in (SIDES if i % 2 == 0 else SIDES[::-1])]


def decide(base, candidate, tolerance, least):
    """(decision, change of the median) for a case, from the times of its calm rounds on each side.

    A difference needs two things: every round of one side beyond every round of the other, and medians
    further apart than `tolerance`. Medians that far apart while the rounds overlap prove nothing.
    """
    if not candidate:
        return UNDECIDED, None
    if not base:
        return NOT_COMPARED, None
    change = statistics.median(candidate) / statistics.median(base) - 1
    if min(len(base), len(candidate)) < least:
        return UNDECIDED, change
    if abs(change) <= tolerance:
        return SAME, change
    if min(candidate) > max(base):
        return SLOWER, change
    if max(candidate) < min(base):
        return FASTER, change
    return UNDECIDED, change


def exit_code(decisions):
    """A regression counts even when another case is undecided."""
    if SLOWER in decisions:
        return REGRESSION
    return NOT_MEASURED if UNDECIDED in decisions or not decisions else OK


def scores(text):
    """{case: (time, unit, processors used by the other programs)} from the JSON of one JMH run."""
    found = {}
    for result in json.loads(text or "[]"):
        metric = result["primaryMetric"]
        others = result["secondaryMetrics"]["others"]["score"]
        found[result["benchmark"].rsplit(".", 1)[1]] = (metric["score"], metric["scoreUnit"], others)
    return found


def compare(cases, runs, quiet, tolerance, least):
    """One row per case from `runs`, a list of (side, scores). Rounds under too much load are left out."""
    rows = []
    for case in cases:
        measured = {side: [found[case] for s, found in runs if s == side and case in found] for side in SIDES}
        calm = {side: [time for time, _, others in measured[side] if others <= quiet] for side in SIDES}
        # No calm round is not the same as a case that the published version does not have.
        if measured["base"] and not calm["base"]:
            decision, change = UNDECIDED, None
        else:
            decision, change = decide(calm["base"], calm["candidate"], tolerance, least)
        unit = next((unit for side in SIDES for _, unit, _ in measured[side]), "")
        busy = sum(len(measured[side]) - len(calm[side]) for side in SIDES)
        rows.append((case, unit, calm["base"], calm["candidate"], busy, change, decision))
    return rows


def summary(title, rows, code, notes):
    def times(values):
        if not values:
            return "—"
        return f"{statistics.median(values):.4g} ({min(values):.4g} – {max(values):.4g}), {len(values)}"

    verdict = {OK: "no regression", REGRESSION: "REGRESSION", NOT_MEASURED: "not measured well enough to tell"}[code]
    lines = [f"# {title}", "", f"**Result: {verdict}.**", "", *(f"- {note}" for note in notes), "",
             "Times: median (lowest – highest), number of calm rounds. Lower is better.", "",
             "| Case | Unit | Base | Candidate | Busy rounds left out | Change | Decision |",
             "|---|---|---|---|---:|---:|---|"]
    for case, unit, base, candidate, busy, change, decision in rows:
        change = "—" if change is None else f"{change:+.1%}"
        lines.append(f"| {case} | {unit} | {times(base)} | {times(candidate)} | {busy} | {change} | {decision} |")
    return "\n".join(lines) + "\n"


class Clock:
    """The time left for the whole command."""

    def __init__(self, minutes):
        self.end = time.monotonic() + minutes * 60

    def left(self):
        left = self.end - time.monotonic()
        if left <= 0:
            raise NotMeasured("the time limit is reached")
        return left


def run(command, log, seconds, cwd=None):
    """Exit code of `command`, whose output goes to `log`. Past the limit, it is killed with its children."""
    with open(log, "ab") as output:
        process = subprocess.Popen([str(part) for part in command], cwd=cwd, stdin=subprocess.DEVNULL, stdout=output,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(seconds)
        except subprocess.TimeoutExpired:
            raise NotMeasured(f"{command[0]} took more than {seconds / 60:.0f} minutes, see {log}") from None
        finally:
            if process.poll() is None:
                # Its own session: this process and its children only. A Gradle daemon leaves it, and stops by itself
                # when its client is gone.
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()


def git(*args, cwd=None):
    try:
        return subprocess.run(["git", *map(str, args)], cwd=cwd or ROOT, check=True, capture_output=True, text=True,
                              timeout=300, stdin=subprocess.DEVNULL,
                              env={**os.environ, "GIT_TERMINAL_PROMPT": "0"}).stdout.strip()
    except subprocess.CalledProcessError as failure:
        raise NotMeasured(f"git {args[0]}: {failure.stderr.strip()}") from None
    except subprocess.TimeoutExpired:
        raise NotMeasured(f"git {args[0]} took more than 5 minutes") from None


def build(revision, folder, log, clock):
    """Builds `revision` with the cases of this checkout; returns its java command and its class path."""
    git("clone", "-q", "--shared", "--no-checkout", ROOT, folder)
    git("checkout", "-q", "--detach", revision, cwd=folder)
    (folder / BENCHMARK).parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(ROOT / BENCHMARK, folder / BENCHMARK)
    script = Path(__file__).with_name("nightly.gradle")
    if run(["./gradlew", "--no-daemon", "--console=plain", "-I", script, ":legio-bench:nightlyLaunch"], log,
           clock.left(), cwd=folder):
        raise NotMeasured(f"{revision[:12]} does not build with {BENCHMARK.name}, see {log}")
    return (folder / "legio-bench/build/nightly/launch.txt").read_text().splitlines()


def measure(options, builds, output, clock):
    """Runs the cases on both sides in turn: a list of (side, scores), cut short by the time limit or the load."""
    runs, stopped = [], None
    java = builds["candidate"][0]  # the same for both sides
    arguments = [f"Nightly\\.({'|'.join(options.cases)})$", "-foe", "false", "-rf", "json"]
    if options.quick:
        arguments += ["-w", "200ms", "-r", "200ms", "-p", "entries=20000", "-p", "life=3"]
    for number, side in enumerate(order(options.rounds), 1):
        name = output / f"{number:02}-{side}"
        print(f"{datetime.datetime.now():%H:%M:%S} run {number} of {2 * options.rounds}: {side}", flush=True)
        try:
            left = clock.left()
            wait = 0 if options.quick else int(min(options.wait * 60, left))
            code = run([java, "-Xmx256m", "-cp", builds[side][1], "io.fginc.legio.bench.Nightly", options.quiet, wait,
                        *arguments, "-rff", f"{name}.json"], f"{name}.log", min(left, wait + RUN_MINUTES * 60))
        except NotMeasured as reason:
            stopped = str(reason)
            break
        if code == BUSY:
            stopped = f"the machine never got quiet in {wait // 60} minutes"
            break
        if code:
            stopped = f"JMH failed, see {name}.log"
            break
        runs.append((side, scores(Path(f"{name}.json").read_text())))
    return runs, stopped


def nightly(options):
    clock = Clock(options.limit)
    if options.candidate == "origin/main":
        git("fetch", "-q", "--tags", "origin", "main:refs/remotes/origin/main")
    candidate = git("rev-parse", "--verify", options.candidate + "^{commit}")
    tag = options.base or git("describe", "--tags", "--match", "v[0-9]*", "--abbrev=0", candidate)
    base = git("rev-parse", "--verify", tag + "^{commit}")
    names = f"{tag} ({base[:12]}) and {options.candidate} ({candidate[:12]})"
    measured = options.results / "measured"
    pair = f"{base} {candidate}"
    if not options.force and (base == candidate or measured.is_file() and measured.read_text().strip() == pair):
        print(f"Nothing new to measure between {names}")
        return OK

    started = datetime.datetime.now()
    output = options.results / f"{started:%Y-%m-%d-%H%M%S}"
    output.mkdir(exist_ok=True)
    builds, runs, stopped = {}, [], None
    with tempfile.TemporaryDirectory(prefix=".work-", dir=options.results) as work:
        try:
            for side, revision in zip(SIDES, (base, candidate)):
                print(f"{datetime.datetime.now():%H:%M:%S} build {side}: {revision[:12]}", flush=True)
                builds[side] = build(revision, Path(work) / side, output / f"build-{side}.log", clock)
            runs, stopped = measure(options, builds, output, clock)
        except NotMeasured as reason:
            stopped = str(reason)
    rows = compare(options.cases, runs, options.quiet, options.tolerance / 100, options.least) if runs else []
    code = exit_code([row[-1] for row in rows])
    notes = [
        f"Base: {tag}, {base[:12]}. Candidate: {options.candidate}, {candidate[:12]}.",
        f"{len(runs)} runs of {2 * options.rounds} in {(datetime.datetime.now() - started).seconds // 60} minutes,"
        f" {os.cpu_count()} processors, {platform.platform()}.",
        f"A difference: every round of one side beyond every round of the other, and medians more than"
        f" {options.tolerance:g} % apart. At least {options.least} calm rounds on each side: other programs use at"
        f" most {options.quiet:g} processors.",
    ]
    if options.quick:
        notes.insert(0, "Quick run: it shows that the command works, its figures mean nothing.")
    if stopped:
        notes.insert(0, f"Stopped early: {stopped}.")
    text = summary(f"Legio performance, {started:%Y-%m-%d %H:%M}", rows, code, notes)
    (output / "summary.md").write_text(text, encoding="utf-8")
    print(f"\n{text}\nResults: {output}")
    if code != NOT_MEASURED and not options.quick and options.cases == CASES:
        measured.write_text(pair + "\n")
    return code


def cases(text):
    chosen = tuple(text.split(","))
    if not set(chosen) <= set(CASES):
        raise argparse.ArgumentTypeError(f"choose among {', '.join(CASES)}")
    return chosen


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--results", type=Path, default=Path.home() / ".local/state/legio-performance",
                        help="folder that receives one folder per run, outside the repository (%(default)s)")
    parser.add_argument("--base", help="revision to compare with (the last v* tag before the candidate)")
    parser.add_argument("--candidate", default="origin/main", help="revision to judge (%(default)s, fetched first)")
    parser.add_argument("--cases", type=cases, default=CASES, help="some of " + ",".join(CASES) + " (all)")
    parser.add_argument("--rounds", type=int, default=6, help="runs of each side (%(default)s)")
    parser.add_argument("--least", type=int, default=5, help="calm runs of each side needed to decide (%(default)s)")
    parser.add_argument("--tolerance", type=float, default=10,
                        help="smallest difference that counts, in %% (%(default)s)")
    parser.add_argument("--quiet", type=float, default=2, help="processors other programs may use (%(default)s)")
    parser.add_argument("--wait", type=float, default=15,
                        help="wait for a quiet machine before a run, in minutes (%(default)s)")
    parser.add_argument("--limit", type=float, default=85, help="limit of the whole command, in minutes (%(default)s)")
    parser.add_argument("--quick", action="store_true",
                        help="small data and short runs under any load: checks the command, the figures mean nothing")
    parser.add_argument("--force", action="store_true", help="measure even when both revisions already were")
    options = parser.parse_args(arguments)
    if options.rounds < options.least:
        parser.error("--rounds must be at least --least")
    if options.quick:
        options.quiet = float(os.cpu_count())
    options.results = options.results.expanduser().resolve()
    if options.results == ROOT or ROOT in options.results.parents:
        parser.error("--results must be outside the repository")
    options.results.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(128 + signal.SIGTERM))  # so that the cleanup runs
    with open(options.results / "lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("Not measured: another run is in progress")
            return NOT_MEASURED
        for left in options.results.glob(".work-*"):  # of a run that was killed
            shutil.rmtree(left, ignore_errors=True)
        try:
            return nightly(options)
        except NotMeasured as reason:
            print(f"Not measured: {reason}")
            return NOT_MEASURED


if __name__ == "__main__":
    sys.exit(main())
