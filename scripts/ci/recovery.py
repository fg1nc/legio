"""Replay recovery tests and collect fresh JUnit evidence for the checked-out revision."""

import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

from simulation_issues import SEED

SUITES = {
    "legio-core:test": [
        "io.fginc.legio.internal.partition.RestartTest",
        "io.fginc.legio.internal.partition.CopyTransfersTest",
        "io.fginc.legio.internal.store.DurablePartitionStoreTest",
        "io.fginc.legio.internal.store.DurablePartitionStoreContractTest",
    ],
    "legio-persistence:test": ["io.fginc.legio.persistence.DiskBlockStoreTest"],
    "legio-core:simTest": [
        "io.fginc.legio.sim.PersistenceSimulationTest",
        "io.fginc.legio.sim.PersistentRemovalSimulationTest",
        "io.fginc.legio.sim.JournalHealthSimulationTest",
        "io.fginc.legio.sim.PartitionEpochRestartSimulationTest",
        "io.fginc.legio.sim.SimulatedRecoveryClockTest",
    ],
}

REQUIRED = {
    "CopyTransfersTest": {"aRestoreThatExpiresInTheQueueNeverSendsOrTakesAnotherTransfersTurn"},
    "PersistenceSimulationTest": {
        "restoreWaitsForLateAcknowledgementsOnlyUntilItsOwnDeadline",
        "anAnnouncementInFlightAtPowerLossCannotReopenAnOldCopy",  # seed 97
    },
    "DiskBlockStoreTest": {
        "closeKeepsTheDirectoryLockedUntilTheLastWriteIsPublished",
        "aLateTaskCannotChangeTheReopenedDirectory",
        "closingFromAHeaderCallbackFailsWithoutReleasingTheDirectory",
    },
}


def check(path, suite):
    if not path.exists():
        print(f"- {suite} — rapport absent")
        return False
    cases = ET.parse(path).findall("testcase")
    passed = set()
    successful = 0
    for case in cases:
        name = case.attrib["name"].split("(")[0]
        if case.find("skipped") is not None:
            print(f"- {suite}.{name} — ignoré")
        elif case.find("failure") is not None or case.find("error") is not None:
            seeds = SEED.findall(ET.tostring(case, encoding="unicode"))
            print(f"- {suite}.{name} — échec, graines {', '.join(sorted(set(seeds))) or 'non précisées'}")
        else:
            passed.add(name)
            successful += 1
    missing = REQUIRED.get(suite, set()) - passed
    for name in sorted(missing):
        print(f"- {suite}.{name} — régression non validée")
    print(f"- {suite} — {successful}/{len(cases)} réussis")
    return bool(cases) and not missing and successful == len(cases)


def main():
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    print(f"### Reprise sur `{sha}` — graines 1 à 100 et reproductions fixes", flush=True)
    command = ["./gradlew", "--no-daemon", "--no-build-cache", "--console=plain", "--continue", "--max-workers=4",
               "-Dlegio.sim.firstSeed=1", "-Dlegio.sim.seeds=100"]
    reports = {}
    for task, classes in SUITES.items():
        module, name = task.split(":")
        command.extend([":" + task, "--rerun"])
        for cls in classes:
            command.extend(["--tests", cls])
            path = Path(module, "build", "test-results", name, f"TEST-{cls}.xml")
            path.unlink(missing_ok=True)  # A failed build must never report an earlier run.
            reports[path] = cls.split(".")[-1]
    result = subprocess.run(command, stdout=sys.stderr)
    print(f"Gradle sans cache, tâches de test forcées, code de sortie {result.returncode}.\n")
    checks = [check(path, suite) for path, suite in reports.items()]
    return result.returncode or int(not all(checks))


if __name__ == "__main__":
    raise SystemExit(main())
