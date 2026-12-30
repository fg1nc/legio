"""Conservative documentation fast path and test timings for the daily Build workflow."""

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
    elif sys.argv[1] == "timings":
        print("### 15 tests les plus longs dans les rapports JUnit (cache compris)\n")
        for seconds, module, name in heapq.nlargest(15, timings(Path.cwd())):
            print(f"    {seconds:7.2f} s  {module}  {name}")
