#!/usr/bin/env python3
"""Opens one GitHub issue (label nuit) when a night check other than the simulations fails, or comments
on the one still open. Environment: RESULTS (the `needs` context of the job, as JSON), GITHUB_TOKEN and the
variables GitHub sets in every job."""

import json
import os

from simulation_issues import GitHub, marker, MARKER

KEY = "night-checks"


def plan(results, open_issues, env):
    failed = sorted(name for name, job in results.items() if job["result"] not in ("success", "skipped"))
    if not failed:
        return []
    body = "Contrôles de nuit en échec : %s\n\n- Commit : %s\n- Run : %s/%s/actions/runs/%s" % (
        ", ".join("`%s` (%s)" % (name, results[name]["result"]) for name in failed),
        env["GITHUB_SHA"], env["GITHUB_SERVER_URL"], env["GITHUB_REPOSITORY"], env["GITHUB_RUN_ID"])
    for issue in open_issues:
        if KEY in MARKER.findall(issue.get("body") or ""):
            return [["comment", issue["number"], "Nouvel échec.\n\n" + body]]
    return [["create", "Contrôles de nuit en échec", body + "\n\n" + marker(KEY)]]


def main():
    github = GitHub(os.environ, "nuit")
    github.ensure_label("Échec d'un contrôle de nuit")
    github.apply(plan(json.loads(os.environ["RESULTS"]), github.open_issues(), os.environ))


if __name__ == "__main__":
    main()
