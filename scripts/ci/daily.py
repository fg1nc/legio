"""What the Build and Nightly workflows run, and what their test reports say."""

import heapq
import os
from pathlib import Path
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

# Pages the Gradle build reads: the demo catalogue packaged with legio-examples, the settings table
# compared with the launcher options, the module inventory of the community check.
CHECKED_BY_THE_BUILD = (b"docs/examples/demos.fr.md", b"docs/reference/configuration.md", b"docs/COMMUNITY.md")

# Checks a pull request gets only when it changes one of these paths (build.yml).
EXTRA_CHECKS = {
    # The chart test compares the version of the chart with the one of Gradle.
    "chart": ("charts", "gradle.properties"),
    "jcache": ("legio-jcache",),
}

# The machines that share the tests of build.yml, and the test tasks each one runs. The lot `rest` runs the
# whole build without these tasks: a new module is tested there until it deserves a lot of its own.
LOTS = {
    "core": (":legio-core:test",),
    "workflow": (":legio-workflow:test",),
    "server": (":legio-server:test",),
    "batch": (":legio-batch:test", ":legio-console:test"),
    "rest": (),
}


def lot_tasks(lot, jcache=False):
    """The Gradle arguments of a lot. The simulations and the demos run at night, the TCK only with `jcache`."""
    if lot != "rest":
        return list(LOTS[lot])
    excluded = ["simTest", ":legio-examples:test"] + ([] if jcache else ["tck"])
    excluded += [task for tasks in LOTS.values() for task in tasks]
    return ["build"] + [word for task in excluded for word in ("-x", task)]


def docs_only(base):
    # Compare the checked-out merge result with the exact base from the event.
    # No rename detection: moving a source into docs must include the deletion.
    if not re.fullmatch("[0-9a-f]{40}", base):
        return False
    try:
        parent = subprocess.check_output(["git", "rev-parse", "HEAD^1"]).strip().decode()
        if parent != base:
            return False
        diff = subprocess.check_output(["git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD"])
    except subprocess.CalledProcessError:
        return False
    return bool(diff) and all(
        path in (b"README.md", b"README.fr.md")
        or (path.startswith(b"docs/") and path.endswith(b".md") and path not in CHECKED_BY_THE_BUILD)
        for path in diff.rstrip(b"\0").split(b"\0")
    )


def extra_checks():
    """The extra checks of the merge result in HEAD. Any doubt, such as a git error, selects the check."""
    # The first parent is the base GitHub merged into, even when main has moved on since the event.
    return [
        name for name, paths in EXTRA_CHECKS.items()
        if subprocess.run(["git", "diff", "--quiet", "HEAD^1", "HEAD", "--", *paths]).returncode
    ]


def not_run(root, task, suite):
    """Why `suite` proves nothing about `task` (module:task), or None when it ran. Some tests may be skipped: a
    contract leaves out what an implementation does not promise. A class whose condition is not met skips them all."""
    module, name = task.split(":")
    report = root / module / "build/test-results" / name / f"TEST-{suite}.xml"
    if not report.is_file():
        return f"{suite}: no report of {task}"
    if all(case.find("skipped") is not None for case in ET.parse(report).iter("testcase")):
        return f"{suite}: every test skipped"
    return None


def timings(root):
    for report in root.glob("*/build/test-results/test/TEST-*.xml"):
        try:
            for case in ET.parse(report).iter("testcase"):
                name = case.get("classname", "") + "." + case.get("name", "")
                # Keep the summary plain text even for parameterized display names.
                yield float(case.get("time", 0)), report.parts[-5], re.sub(r"[^\w.$()-]", "_", name)[:160]
        except (ET.ParseError, OSError, ValueError):
            print(f"Cannot read {report}", file=sys.stderr)


if __name__ == "__main__":
    if sys.argv[1] == "docs":
        if docs_only(os.environ["BASE_SHA"]):
            print("docs=true")
    elif sys.argv[1] == "extra":
        for check in extra_checks():
            print(f"{check}=true")
    elif sys.argv[1] == "tasks":
        # daily.py tasks <lot>
        print(*lot_tasks(sys.argv[2], os.environ.get("JCACHE") == "true"))
    elif sys.argv[1] == "ran":
        # daily.py ran <module>:<task> <test class>
        sys.exit(not_run(Path.cwd(), *sys.argv[2:]))
    elif sys.argv[1] == "timings":
        print("### 15 tests les plus longs dans les rapports JUnit (cache compris)\n")
        for seconds, module, name in heapq.nlargest(15, timings(Path.cwd())):
            print(f"    {seconds:7.2f} s  {module}  {name}")
