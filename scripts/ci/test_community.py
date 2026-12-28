"""Check that nothing private enters the build of Community."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import community

ROOT = Path(__file__).resolve().parents[2]


class CommunityTest(unittest.TestCase):
    def test_only_the_tools_and_a_blank_home_reach_the_build(self):
        caller = {"PATH": "/bin", "JAVA_HOME": "/java", "HOME": "/home/me", "GITHUB_TOKEN": "secret",
                  "GRADLE_USER_HOME": "/home/me/.gradle", "LEGIO_HTTP_TOKEN": "secret", "GRADLE_OPTS": "-Dtoken=secret"}
        self.assertEqual(community.environment(Path("/blank"), caller),
                         {"PATH": "/bin", "JAVA_HOME": "/java", "HOME": "/blank", "GRADLE_USER_HOME": "/blank/gradle"})

    def test_the_gradle_check_names_every_private_source(self):
        with tempfile.TemporaryDirectory() as temp:
            project = Path(temp)
            for name in ("gradle", "docs", "legio-api/web", "legio-new"):
                (project / name).mkdir(parents=True)
            shutil.copy(ROOT / "gradle/community.gradle.kts", project / "gradle")
            (project / "settings.gradle").write_text("include 'legio-api', 'legio-new'")
            (project / "docs/COMMUNITY.md").write_text("| [`legio-api`](x) | API |\n| [`legio-old`](x) | Old |\n")
            (project / "legio-api/web/package-lock.json").write_text(
                '"resolved": "https://registry.npmjs.org/a.tgz"\n"resolved": "https://npm.example.com/b.tgz"\n')
            (project / "build.gradle").write_text("""
                apply from: 'gradle/community.gradle.kts'
                subprojects { apply plugin: 'java'; repositories { mavenCentral() } }
                project(':legio-api') {
                    repositories { maven { name = 'store'; url = 'https://maven.example.com/private' } }
                    dependencies { implementation files('vendor.jar'); runtimeOnly files(tasks.named('jar')) }
                }
            """)
            gradlew = ROOT / ("gradlew.bat" if os.name == "nt" else "gradlew")
            run = subprocess.run([gradlew, "check", "--console=plain"], cwd=project,
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            found = [line.strip() for line in run.stdout.partition("must stay public:\n")[2].partition("\n\n")[0].splitlines()]
            self.assertCountEqual(found, [
                ":legio-api downloads from store (https://maven.example.com/private), which is not a public source",
                ":legio-api takes local files in implementation: vendor.jar",
                "legio-api/web/package-lock.json downloads https://npm.example.com/b.tgz",
                "legio-new is missing from docs/COMMUNITY.md",
                "docs/COMMUNITY.md lists legio-old, which is not a module",
            ], run.stdout)


if __name__ == "__main__":
    unittest.main()
