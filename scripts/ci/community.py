"""Build and run Community from the files of HEAD alone: no secret, no cache, then no network.

    python3 -B scripts/ci/community.py

Needs git and Java 25 (JAVA_HOME). Downloads every public dependency into a temporary directory, then
removes it. The second step runs without the network, or the script fails.
"""
import os
import subprocess
import sys
import tempfile
from pathlib import Path

# Whatever else the caller has (tokens, LEGIO_*, proxies, Gradle options) stays outside.
KEPT = ("PATH", "JAVA_HOME", "LANG", "TMPDIR")
SCENARIO = [":legio-server:test", "--tests", "io.fginc.legio.server.CommunityProcessTest"]
# With the scenario, so that Gradle also downloads what running the tests needs.
BUILD = ["assemble", "testClasses", "checkCommunity", *SCENARIO]

MAC = """(version 1)(allow default)(deny network*)
(allow network-bind network-inbound (local ip "*:*"))(allow network-outbound (remote ip "localhost:*"))
(allow network* (local unix))(allow network-outbound (remote unix))"""
# By address too: a cut that only stops name resolution is not one.
REACH = """import socket, sys
for host in ('repo.maven.apache.org', '1.1.1.1'):
    try: socket.create_connection((host, 443), 5)
    except OSError as error: print(host, 'unreachable:', error)
    else: sys.exit(0)
sys.exit(1)"""


def environment(home, source=os.environ):
    kept = {name: source[name] for name in KEPT if name in source}
    return kept | {"HOME": str(home), "GRADLE_USER_HOME": str(home / "gradle")}


def isolated(platform=sys.platform):
    """The prefix of a command that reaches this machine only."""
    if platform == "darwin":
        return ["sandbox-exec", "-p", MAC]
    return ["unshare", "--user", "--map-current-user", "--net", "--keep-caps",
            "sh", "-c", 'ip link set lo up && exec "$@"', "sh"]


def main():
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    with tempfile.TemporaryDirectory(prefix="community-", ignore_cleanup_errors=True) as directory:
        root = Path(directory).resolve()
        home, checkout = root / "home", root / "checkout"
        for path in (home, checkout):
            path.mkdir()
        archive = root / "head.tar"
        subprocess.run(["git", "archive", "--output", str(archive), sha], check=True)
        subprocess.run(["tar", "-xf", str(archive), "-C", str(checkout)], check=True)
        env = environment(home)

        def run(command, offline=False):
            print("$", "offline:" if offline else "", " ".join(command), flush=True)
            return subprocess.run([*isolated(), *command] if offline else command, cwd=checkout, env=env).returncode

        gradle = ["./gradlew", "--no-daemon", "--no-build-cache", "--console=plain", f"-Duser.home={home}"]
        if run([*gradle, *BUILD]):
            return "The blank checkout does not build, or its servers do not work."
        python = [sys.executable, "-I", "-c"]
        if run([*python, "pass"], offline=True):
            return "Cannot cut the network on this machine."
        if run([*python, REACH], offline=True) == 0:
            return "The network is still there."
        if run([*gradle, "--offline", *SCENARIO, "--rerun"], offline=True):
            return "Community does not work without the network."
    print(f"Community builds from a blank checkout and works offline: {sha}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
