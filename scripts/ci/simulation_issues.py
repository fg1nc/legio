#!/usr/bin/env python3
"""Opens or updates GitHub issues for the failures of the nightly simulations (label
simulation-nocturne).

Reads, for each series, the directory of its artifact (status.env, JUnit XML of simTest) and:
- for each failed test: an open issue with the label for this test gets a comment (new seed, date,
  run); without one, a new issue is opened;
- a series cancelled, stopped by its time limit or without results: one issue "série interrompue",
  with the same rule (a comment if it is already open), and no test issue for that series.

The texts come from the XML results, never from the raw log. Nothing read from the results goes
through a shell: titles and bodies are sent as JSON to the GitHub API.

Usage (in the workflow):
  simulation_issues.py --series fixed=DIR --series new=DIR
Environment: GITHUB_REPOSITORY, GITHUB_TOKEN, GITHUB_SHA, GITHUB_SERVER_URL, GITHUB_RUN_ID, RUN_DATE.
--dry-run FILE reads the open issues from FILE (JSON list of {number, title, body}) and prints the
actions instead of calling the API.
"""

import argparse
import glob
import json
import os
import re
import sys
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

LABEL = "simulation-nocturne"
TITLE = "Simulation de nuit"
INTERRUPTED_KEY = "interrupted"
SEED = re.compile(r"Simulation failed with seed (-?\d+)")
MARKER = re.compile(r"<!-- legio-sim: (\S+) -->")
SERIES_NAMES = {"fixed": "base fixe", "new": "tirages du jour"}


def marker(key):
    return "<!-- legio-sim: %s -->" % key


def read_status(directory):
    """The KEY=VALUE lines of status.env, or {} when the series left none."""
    status = {}
    path = os.path.join(directory, "status.env")
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                key, sep, value = line.strip().partition("=")
                if sep:
                    status[key] = value
    return status


def failures(directory):
    """The failed tests of the JUnit XML under directory: (Class.method, seed or None, message)."""
    found = []
    pattern = os.path.join(directory, "**", "test-results", "**", "TEST-*.xml")
    for path in sorted(glob.glob(pattern, recursive=True)):
        root = ET.parse(path).getroot()
        for case in root.iter("testcase"):
            for problem in list(case.findall("failure")) + list(case.findall("error")):
                method = re.sub(r"\(.*\)$", "", case.get("name", "")).strip()
                test = "%s.%s" % (case.get("classname", ""), method)
                text = (problem.get("message") or "") + "\n" + (problem.text or "")
                seed = SEED.search(text)
                found.append((test, int(seed.group(1)) if seed else None, problem.get("message") or ""))
                break
    return found


def series_state(directory):
    """('ok' | 'failed' | 'interrupted', status, failures)."""
    status = read_status(directory) if directory and os.path.isdir(directory) else {}
    outcome = status.get("outcome")
    found = failures(directory) if status else []
    if outcome == "success":
        return "ok", status, []
    if outcome == "failure" and status.get("gradle_finished") == "true" and found:
        return "failed", status, found
    # Cancelled, killed by the time limit, Gradle stopped before its results, or no status at all.
    return "interrupted", status, []


def fence(text):
    return "```\n" + text.replace("```", "'''") + "\n```"


def task(test):
    return ":legio-offheap:simTest" if test.startswith("io.fginc.legio.offheap.") else ":legio-core:simTest"


def replay(test, seed):
    return "./gradlew %s --tests '%s' -Dlegio.sim.seed=%d" % (task(test), test, seed)


def context(series, status, env):
    run = "%s/%s/actions/runs/%s" % (env["GITHUB_SERVER_URL"], env["GITHUB_REPOSITORY"], env["GITHUB_RUN_ID"])
    lines = [
        "- Série : %s (`%s`)" % (SERIES_NAMES.get(series, series), series),
        "- Date : %s" % env.get("RUN_DATE", "?"),
        "- Commit : %s" % env["GITHUB_SHA"],
    ]
    lines.append("- Run : %s" % run)
    if status.get("first"):
        first = int(status["first"])
        lines.append("- Graines de la série : %d à %d" % (first, first + int(status.get("count", "1000")) - 1))
    return "\n".join(lines)


def test_text(series, status, env, test, seed, message):
    if seed is not None:
        how = "Graine : **%d**\n\nRejouer :\n\n%s" % (seed, fence(replay(test, seed)))
    else:
        first = status.get("first", "1")
        how = (
            "Graine : non trouvée dans le message (le test a échoué hors d'une graine précise).\n\n"
            "Relancer toute la série de ce test :\n\n%s"
            % fence("./gradlew %s --tests '%s' -Dlegio.sim.firstSeed=%s -Dlegio.sim.seeds=%s"
                    % (task(test), test, first, status.get("count", "1000")))
        )
    excerpt = "\n".join(message.splitlines()[:15])
    return "%s\n\n%s\n\nMessage :\n\n%s" % (context(series, status, env), how, fence(excerpt))


def plan(states, open_issues, env):
    """The actions to take: ['create', title, body] or ['comment', number, body]."""
    tracked = {}
    for issue in open_issues:
        for key in MARKER.findall(issue.get("body") or ""):
            tracked.setdefault(key, issue["number"])
    actions, opened = [], {}

    def report(key, title, body, again):
        if key in tracked:
            actions.append(["comment", tracked[key], again + "\n\n" + body])
        elif key in opened:  # the same night, the other series: one issue for both
            opened[key][2] = opened[key][2].replace(marker(key), "---\n\n" + body + "\n\n" + marker(key))
        else:
            opened[key] = ["create", title, body + "\n\n" + marker(key)]
            actions.append(opened[key])

    for series, (state, status, found) in states.items():
        if state == "interrupted":
            body = (
                "La série de simulation s'est arrêtée avant ses résultats (annulée, limite de "
                "temps atteinte ou Gradle interrompu). Aucune issue de test n'est ouverte pour elle.\n\n"
                + context(series, status, env)
            )
            report(INTERRUPTED_KEY, "%s : série interrompue" % TITLE, body, "Nouvelle interruption.")
            continue
        for test, seed, message in found:
            report(test, "%s : %s échoue" % (TITLE, test),
                   test_text(series, status, env, test, seed, message), "Nouvel échec.")
    return actions


class GitHub:
    def __init__(self, env, label):
        self.label = label
        self.base = "%s/repos/%s" % (env.get("GITHUB_API_URL", "https://api.github.com"), env["GITHUB_REPOSITORY"])
        self.token = env["GITHUB_TOKEN"]

    def call(self, method, path, data=None):
        request = urllib.request.Request(
            self.base + path,
            method=method,
            data=None if data is None else json.dumps(data).encode(),
            headers={
                "Authorization": "Bearer " + self.token,
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            },
        )
        with urllib.request.urlopen(request) as response:
            return json.loads(response.read() or b"null")

    def ensure_label(self, description):
        try:
            self.call("POST", "/labels", {"name": self.label, "color": "b60205", "description": description})
        except urllib.error.HTTPError as e:
            if e.code != 422:  # 422: the label exists
                raise

    def open_issues(self):
        issues, page = [], 1
        while True:
            batch = self.call("GET", "/issues?state=open&labels=%s&per_page=100&page=%d" % (self.label, page))
            issues += [i for i in batch if "pull_request" not in i]
            if len(batch) < 100:
                return issues
            page += 1

    def apply(self, actions):
        for action in actions:
            if action[0] == "create":
                issue = self.call("POST", "/issues", {"title": action[1], "body": action[2], "labels": [self.label]})
                print("issue #%d : %s" % (issue["number"], action[1]))
            else:
                self.call("POST", "/issues/%d/comments" % action[1], {"body": action[2]})
                print("commentaire sur #%d" % action[1])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--series", action="append", default=[], help="NAME=DIR")
    parser.add_argument("--dry-run", metavar="ISSUES_JSON")
    args = parser.parse_args()
    env = dict(os.environ)
    states = {}
    for item in args.series:
        name, _, directory = item.partition("=")
        states[name] = series_state(directory)
        print("%s: %s, %d test(s) en échec" % (name, states[name][0], len(states[name][2])))
    if args.dry_run:
        with open(args.dry_run, encoding="utf-8") as f:
            actions = plan(states, json.load(f), env)
        print(json.dumps(actions, ensure_ascii=False, indent=2))
        return 0
    github = GitHub(env, LABEL)
    if not any(state != "ok" for state, _, _ in states.values()):
        return 0
    github.ensure_label("Échec de la simulation de nuit")
    github.apply(plan(states, github.open_issues(), env))
    return 0


if __name__ == "__main__":
    sys.exit(main())
