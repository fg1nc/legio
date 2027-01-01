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
        path in (b"README.md", b"README.fr.md", b"CONTRIBUTING.md", b"CONTRIBUTING.fr.md", b"ARCHITECTURE.md",
                 b"CHANGELOG.md", b"ROADMAP.md", b"SECURITY.md", b"SECURITY.fr.md")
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


def skipped_or_missing(root, task, suite):
    """Why `suite` is no proof that its tests ran in `task` (module:task), or None when every one of them did."""
    module, name = task.split(":")
    report = root / module / "build/test-results" / name / f"TEST-{suite}.xml"
    if not report.is_file():
        return f"{suite}: no report of {task}"
    cases = list(ET.parse(report).iter("testcase"))
    skipped = [case.get("name", "") for case in cases if case.find("skipped") is not None]
    if not cases or skipped:
        return f"{suite}: {len(skipped)} of {len(cases)} tests skipped"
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
    elif sys.argv[1] == "ran":
        # daily.py ran <module>:<task> <test class>
        sys.exit(skipped_or_missing(Path.cwd(), *sys.argv[2:]))
    elif sys.argv[1] == "timings":
        print("### 15 tests les plus longs dans les rapports JUnit (cache compris)\n")
        for seconds, module, name in heapq.nlargest(15, timings(Path.cwd())):
            print(f"    {seconds:7.2f} s  {module}  {name}")
