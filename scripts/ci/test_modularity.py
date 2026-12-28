"""Run the actual Gradle checks on deliberately broken modules, without touching Legio."""

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class ModularityTest(unittest.TestCase):
    def test_check_catches_violations_including_in_a_new_module(self):
        with tempfile.TemporaryDirectory() as temp:
            project = Path(temp)
            (project / "gradle").mkdir()
            for name in ("libs.versions.toml", "modularity.gradle.kts"):
                shutil.copy(ROOT / "gradle" / name, project / "gradle")

            def write(path, text):
                target = project / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(text, encoding="utf-8")

            # Keep entries in both modules, change a return type and remove one entry per module.
            baseline = """io.fginc.legio.LegioNode
io.fginc.legio.LegioNode.close(): void
io.fginc.legio.MemberContext
io.fginc.legio.Removed
io.fginc.legio.api.Legio
io.fginc.legio.api.Legio.close(): void
io.fginc.legio.api.Removed
io.fginc.legio.spi.Settings
io.fginc.legio.spi.Settings.limit(): int
"""
            write("gradle/core-surface.txt", baseline)
            modules = ["legio-api", "legio-core", "extension", "tools", "transitive"]
            for name in modules:
                (project / name).mkdir()
            write("settings.gradle", "include " + ", ".join(map(repr, modules)))
            write("build.gradle", """
                apply from: 'gradle/modularity.gradle.kts'
                subprojects { apply plugin: 'java-library' }
                project(':legio-api') {
                    dependencies { compileOnly files('local') }
                }
                project(':legio-core') {
                    dependencies {
                        api project(':legio-api')
                        runtimeOnly project(':tools')
                    }
                }
                project(':extension') {
                    dependencies { implementation project(':legio-core') }
                }
                project(':tools') {
                    dependencies {
                        implementation project(':transitive')
                        testImplementation project(':legio-core')
                    }
                    test.enabled = false
                }
            """)
            (project / "legio-api/local").mkdir()
            write("legio-core/src/main/java/io/fginc/legio/LegioNode.java", """
                package io.fginc.legio;
                public class LegioNode {
                    public void close() {}
                    public void newService() {}
                    public record ExtraService(int number) {}
                }
            """)
            write("legio-api/src/main/java/io/fginc/legio/api/Legio.java", """
                package io.fginc.legio.api;
                public interface Legio { void close(); }
            """)
            write("legio-core/src/main/java/io/fginc/legio/MemberContext.java", """
                package io.fginc.legio;
                public class MemberContext { public void attach() {} }
            """)
            write("legio-core/src/main/java/io/fginc/legio/spi/Settings.java", """
                package io.fginc.legio.spi;
                public interface Settings {
                    long limit();
                    interface Nested { java.util.List<String> values(); }
                }
            """)
            write("legio-core/src/main/java/io/fginc/legio/engine/Host.java", """
                package io.fginc.legio.engine;
                public interface Host { void start(); }
            """)
            write("legio-core/src/main/java/io/fginc/legio/internal/dataset/Engine.java", """
                package io.fginc.legio.internal.dataset;
                public class Engine {
                    java.net.http.HttpClient http;
                    java.lang.management.ThreadMXBean threads;
                }
            """)
            leak = "package example; class Leak { io.fginc.legio.internal.dataset.Engine engine; }"
            write("extension/src/main/java/example/Leak.java", leak)
            write("tools/src/test/java/example/Leak.java", leak)

            gradlew = ROOT / ("gradlew.bat" if os.name == "nt" else "gradlew")
            run = subprocess.run([gradlew, "check", "--continue", "--console=plain"], cwd=project,
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            out = run.stdout
            self.assertNotEqual(run.returncode, 0, out)
            self.assertIn("Forbidden production dependency on compileClasspath: local", out, out)
            self.assertIn("Forbidden production dependency on runtimeClasspath: project ':tools'", out, out)
            self.assertIn("Forbidden production dependency on runtimeClasspath: project ':transitive'", out, out)
            self.assertIn("io.fginc.legio.LegioNode.newService()", out, out)
            self.assertIn("io.fginc.legio.LegioNode$ExtraService", out, out)
            self.assertRegex(out, r"(?m)^ +io\.fginc\.legio\.internal\.dataset\.Engine$", out)
            self.assertIn("io.fginc.legio.internal.dataset.Engine -> java.net.http.HttpClient", out, out)
            self.assertIn("io.fginc.legio.internal.dataset.Engine -> java.lang.management.ThreadMXBean", out, out)
            self.assertIn("example.Leak.engine", out, out)
            self.assertNotIn("io.fginc.legio.LegioNode.close()", out, out)
            self.assertNotIn("io.fginc.legio.api.Legio.close()", out, out)
            self.assertIn("Obsolete core surface", out, out)
            self.assertIn("io.fginc.legio.Removed", out, out)
            self.assertIn("io.fginc.legio.api.Removed", out, out)
            self.assertIn("io.fginc.legio.MemberContext.attach(): void", out, out)
            self.assertIn("io.fginc.legio.spi.Settings.limit(): int", out, out)
            self.assertIn("io.fginc.legio.spi.Settings.limit(): long", out, out)
            self.assertIn("io.fginc.legio.spi.Settings$Nested.values(): java.util.List<java.lang.String>", out, out)
            self.assertIn("io.fginc.legio.engine.Host.start(): void", out, out)
            self.assertEqual((project / "gradle/core-surface.txt").read_text(), baseline)
            self.assertNotIn("Forbidden production dependency on compileClasspath: project ':legio-api'", out, out)
            self.assertIn(":tools:compileTestJava", out, out)
            self.assertCountEqual(
                re.findall(r"^> Task (\S+) FAILED$", out, re.MULTILINE),
                [":legio-core:checkModularity", ":legio-api:checkModularity", ":extension:checkModularity"], out,
            )
