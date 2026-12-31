import com.github.benmanes.gradle.versions.updates.DependencyUpdatesTask

plugins {
    alias(libs.plugins.dependency.updates)
    alias(libs.plugins.jib) apply false
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.graalvm.native) apply false
}

// On demand only, one report for all modules.
tasks.named<DependencyUpdatesTask>("dependencyUpdates") {
    revision = "release"
    rejectPreReleases = true
    outputFormatter = "plain,json"
}

val palantirJavaFormat = libs.versions.palantir.java.format.get()

// org.gradle.parallel builds the modules side by side, but the tests of different modules open
// real sockets and use timing: this service caps how many test tasks run at once, one per four
// processors and at most three. The 4-vCPU CI runners thus run one at a time: three at once
// overloaded them and made the timing-sensitive tests fail.
abstract class TestSlot : BuildService<BuildServiceParameters.None>
val testSlot = gradle.sharedServices.registerIfAbsent("testSlot", TestSlot::class) {
    maxParallelUsages.set((Runtime.getRuntime().availableProcessors() / 4).coerceIn(1, 3))
}

tasks.register("console") {
    group = "application"
    description = "Starts the interactive Legio console (a cluster node): ./gradlew console"
    dependsOn(":legio-console:run")
}

abstract class DemoTask : DefaultTask() {
    private fun rostraOption(flag: String) {
        require(project.providers.gradleProperty("demo").orNull == "rostra") {
            "$flag requires -Pdemo=rostra"
        }
        project.project(":legio-examples").tasks.named<JavaExec>("run") { args(flag) }
    }

    @org.gradle.api.tasks.options.Option(option = "no-browser", description = "Print the Rostra URL without opening it")
    fun noBrowser() = rostraOption("--no-browser")

    @org.gradle.api.tasks.options.Option(option = "lan", description = "Run one Rostra member on this host")
    fun lan() = rostraOption("--lan")
}

tasks.register<DemoTask>("demo") {
    group = "application"
    description = "Runs a demo of legio-examples: ./gradlew demo -Pdemo=<name>; without -Pdemo, lists them"
    dependsOn(":legio-examples:run")
}

// Development launchers on the PATH. `./gradlew devInstall` runs installDist for each application
// and links its start script into a directory of the PATH: ~/.local/bin by default, or
// -PbinDir=<dir>. The links point into this checkout's build/install directories, so a later
// installDist (or devInstall) refreshes them, and devInstall from another worktree re-points them.
// A file in the way that is not a symbolic link is never replaced. Needs symbolic links (macOS, Linux).
// -Pnative links the programs of a release instead of the JVM scripts: the native executable of `legio`
// (:legio-cli:nativeCompile, which needs GRAALVM_HOME, or JAVA_HOME, on a GraalVM with native-image), and
// legio-server and legio-console with their own Java (packageImage, see gradle/app-package.gradle.kts).
val devLaunchers = mapOf(
    "legio-server" to ":legio-server",
    "legio-console" to ":legio-console",
    "legio-demo" to ":legio-examples",
    "legio-chaos" to ":legio-chaos",
    "legio" to ":legio-cli",
)
val devPackages = listOf("legio-server", "legio-console")
val devBinDir: Provider<File> = providers.gradleProperty("binDir")
    .map { if (it == "~" || it.startsWith("~/")) System.getProperty("user.home") + it.substring(1) else it }
    .orElse(System.getProperty("user.home") + "/.local/bin")
    .map { file(it) }
// -Pnative or -Pnative=true; -Pnative=false keeps the JVM script.
val devNative = providers.gradleProperty("native").map { it != "false" }.getOrElse(false)

tasks.register("devInstall") {
    group = "application"
    description = "Installs the Legio launchers and links them into ~/.local/bin (or -PbinDir=<dir>); " +
        "-Pnative links the native legio, and the server and console with their own Java"
    dependsOn(devLaunchers.values.map { "$it:installDist" })
    if (devNative) dependsOn(":legio-cli:nativeCompile", devPackages.map { ":$it:packageImage" })
    val binDir = devBinDir
    val targets = devLaunchers.mapValues { (name, path) ->
        val file = when {
            devNative && name == "legio" -> "native/nativeCompile/legio"
            devNative && name in devPackages && System.getProperty("os.name").startsWith("Mac") ->
                "package/image/$name.app/Contents/MacOS/$name"
            devNative && name in devPackages -> "package/image/$name/bin/$name"
            else -> "install/$name/bin/$name"
        }
        project(path).layout.buildDirectory.file(file).get().asFile.toPath()
    }
    doLast {
        val dir = binDir.get().toPath()
        java.nio.file.Files.createDirectories(dir)
        for ((name, target) in targets) {
            check(java.nio.file.Files.isExecutable(target)) { "Missing launcher $target" }
            val link = dir.resolve(name)
            if (java.nio.file.Files.exists(link, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                check(java.nio.file.Files.isSymbolicLink(link)) {
                    "$link exists and is not a symbolic link: remove it or choose -PbinDir"
                }
                java.nio.file.Files.delete(link)
            }
            java.nio.file.Files.createSymbolicLink(link, target)
            logger.lifecycle("$link -> $target")
        }
        val path = System.getenv("PATH").orEmpty().split(File.pathSeparator)
        if (path.none { File(it).absoluteFile.toPath().normalize() == dir.toAbsolutePath().normalize() }) {
            logger.warn("$dir is not on the PATH: add it to your shell profile")
        }
    }
}

// Tests take their ports from TestPorts (module legio-testing): a port probed with
// `new ServerSocket(0)` and closed again comes from the ephemeral range, where another process of a
// parallel build can take it before the node binds it. A server that binds port 0 and keeps it is fine.
val checkTestPorts = tasks.register("checkTestPorts") {
    group = "verification"
    description = "Fails when a test picks its port with new ServerSocket(0) instead of TestPorts"
    val sources = fileTree(rootDir) {
        include("*/src/test/**/*.java")
        exclude("**/build/**")
    }
    inputs.files(sources)
    doLast {
        val offenders = sources.files.filter { Regex("""ServerSocket\(\s*0\s*[,)]""").containsMatchIn(it.readText()) }
        check(offenders.isEmpty()) {
            "Take test ports from io.fginc.legio.TestPorts, not new ServerSocket(0):\n" +
                offenders.joinToString("\n") { "  " + it.relativeTo(rootDir) }
        }
    }
}
tasks.register("devUninstall") {
    group = "application"
    description = "Removes the Legio launcher links from ~/.local/bin (or -PbinDir=<dir>)"
    val binDir = devBinDir
    val names = devLaunchers.keys
    doLast {
        val dir = binDir.get().toPath()
        for (name in names) {
            val link = dir.resolve(name)
            // Only a link made by devInstall: a symbolic link into some checkout's build/install
            // (JVM scripts), build/native (native executable) or build/package (with its own Java).
            val target = if (java.nio.file.Files.isSymbolicLink(link)) {
                java.nio.file.Files.readSymbolicLink(link).toString()
            } else ""
            if (target.contains("/build/install/") || target.contains("/build/native/") ||
                target.contains("/build/package/")) {
                java.nio.file.Files.delete(link)
                logger.lifecycle("Removed $link")
            }
        }
    }
}

apply(from = "gradle/modularity.gradle.kts")
apply(from = "gradle/community.gradle.kts")

subprojects {
    plugins.withType<JavaPlugin> {
        tasks.named("check") { dependsOn(checkTestPorts) }
    }
}

// LICENSE and NOTICE at the root of every application distribution (installDist, distZip, distTar). The
// packages with their own Java add them in gradle/app-package.gradle.kts.
val legalFiles = listOf(layout.projectDirectory.file("LICENSE"), layout.projectDirectory.file("NOTICE"))
subprojects {
    plugins.withType<ApplicationPlugin> {
        extensions.configure<DistributionContainer> {
            named("main") { contents { from(legalFiles) } }
        }
    }
}

subprojects {
    group = "io.fginc.legio"
    version = rootProject.version

    repositories {
        mavenCentral()
    }

    plugins.withType<JavaPlugin> {
        // The build time in the jars (task buildTime) must not run the tests of the other modules again.
        normalization {
            runtimeClasspath {
                ignore("io/fginc/legio/internal/node/build.properties")
                ignore("io/fginc/legio/operations/build.properties")
            }
        }
        // Formatting: `./gradlew spotlessApply` rewrites the sources, `check` (and so `build`)
        // fails on unformatted code. Palantir Java Format: 4-space indent, 120 columns.
        apply(plugin = "com.diffplug.spotless")
        extensions.configure<com.diffplug.gradle.spotless.SpotlessExtension> {
            java {
                palantirJavaFormat(palantirJavaFormat).formatJavadoc(false)
                removeUnusedImports()
                formatAnnotations()
                trimTrailingWhitespace()
                endWithNewline()
            }
        }
        // Palantir Java Format runs inside Gradle's JVM and reads javac internals: 2.103.0 breaks on
        // JDK 27 (NoSuchFieldError JCCompilationUnit.endPositions). The JVM major is part of the
        // cache key, so a result computed on one JDK is never replayed on another through the
        // shared build cache, and on an unsupported JDK the task says what to do.
        tasks.withType<com.diffplug.gradle.spotless.SpotlessTask>().configureEach {
            val gradleJvm = JavaVersion.current()
            inputs.property("gradleJvmMajor", gradleJvm.majorVersion)
            doFirst {
                if (gradleJvm > JavaVersion.VERSION_26) {
                    throw GradleException(
                        "palantir-java-format $palantirJavaFormat does not run on JDK ${gradleJvm.majorVersion}: " +
                            "run Gradle on JDK 25 or 26 (e.g. `sdk use java 25.0.5.1+2-tem`).")
                }
            }
        }
        val client = project.name in setOf("legio-api", "legio-operations-api", "legio-nuntius", "legio-query-cache", "legio-jdbc", "legio-ids")
        val target = when {
            client -> JavaVersion.VERSION_17
            project.name == "legio-render" || project.name.startsWith("legio-nuntius-") -> JavaVersion.VERSION_21
            else -> JavaVersion.VERSION_25
        }
        extensions.configure<JavaPluginExtension> {
            sourceCompatibility = target
            targetCompatibility = target
        }
        tasks.withType<JavaCompile>().configureEach {
            // Gradle runs on JDK 25, including for Java 17 and 21 consumers.
            options.release.set(target.majorVersion.toInt())
            options.encoding = "UTF-8"
            options.compilerArgs.addAll(listOf("-Xlint:all,-serial,-processing", "-Werror"))
        }
        tasks.withType<JavaExec>().configureEach {
            // Gradle pipes the program's output, so the program never sees a terminal and
            // LEGIO_LOG_COLOR=auto would turn the banner's and the console screen's colors off (the
            // Logback logs are colored anyway). `run` forces them unless the caller set
            // LEGIO_LOG_COLOR or NO_COLOR, or asked Gradle for --console=plain.
            val plain = gradle.startParameter.consoleOutput ==
                org.gradle.api.logging.configuration.ConsoleOutput.Plain
            if (System.getenv("LEGIO_LOG_COLOR") == null && System.getenv("NO_COLOR").isNullOrEmpty() && !plain) {
                environment("LEGIO_LOG_COLOR", "always")
            }
        }
        val testJvm = when {
            client && providers.gradleProperty("java17ClientTests").isPresent -> 17
            target != JavaVersion.VERSION_25 && providers.gradleProperty("java21ClientTests").isPresent -> 21
            else -> null
        }
        if (testJvm != null) {
            val toolchains = extensions.getByType<JavaToolchainService>()
            tasks.withType<Test>().configureEach {
                javaLauncher.set(toolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(testJvm)) })
            }
        }
        tasks.withType<Test>().configureEach {
            usesService(testSlot)
            useJUnitPlatform()
            testLogging {
                events("passed", "failed", "skipped")
                exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
            }
        }
    }
}

subprojects {
    plugins.withType<JavaPlugin> {
        if (name in setOf("legio-chaos", "legio-bench", "legio-benchmark", "legio-stress", "legio-testing", "legio-service-test")) return@withType
        apply(plugin = "maven-publish")
        extensions.configure<JavaPluginExtension> {
            withSourcesJar()
            withJavadocJar()
        }
        tasks.withType<Javadoc>().configureEach {
            (options as StandardJavadocDocletOptions).addBooleanOption("Xdoclint:all,-missing", true)
        }
        extensions.configure<PublishingExtension> {
            publications.create<MavenPublication>("legio") {
                from(components["java"])
                if (project.name == "legio-core") artifactId = "legio"
                pom {
                    name.set(project.name)
                    description.set("Legio distributed JVM data grid – ${project.name}")
                    url.set("https://github.com/fg1nc/legio")
                    licenses {
                        license {
                            name.set("Apache-2.0")
                            url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                        }
                    }
                    developers {
                        developer {
                            name.set("Vincent Wiencek")
                            url.set("https://github.com/vwiencek")
                        }
                    }
                    scm {
                        connection.set("scm:git:https://github.com/fg1nc/legio.git")
                        url.set("https://github.com/fg1nc/legio")
                    }
                }
            }
            repositories.maven {
                name = "staging"
                url = rootProject.layout.buildDirectory.dir("staging").get().asFile.toURI()
            }
            if (providers.gradleProperty("githubRelease").orNull == "true") {
                repositories.maven {
                    name = "GitHub"
                    url = uri("https://maven.pkg.github.com/fg1nc/legio")
                    credentials {
                        username = System.getenv("GITHUB_ACTOR")
                        password = System.getenv("GITHUB_TOKEN")
                    }
                }
            }
        }
    }
}

subprojects {
    pluginManager.withPlugin("com.google.cloud.tools.jib") {
        val githubRelease = providers.gradleProperty("githubRelease").orNull == "true"
        val publishing = githubRelease || gradle.startParameter.taskNames.any { it.substringAfterLast(':') == "jib" }

        extensions.configure<com.google.cloud.tools.jib.gradle.JibExtension> {
            val server = project.name == "legio-server"
            val repository = if (server) "legio" else "legio-console"
            from {
                if (publishing) {
                    platforms {
                        platform {
                            architecture = "amd64"
                            os = "linux"
                        }
                        platform {
                            architecture = "arm64"
                            os = "linux"
                        }
                    }
                }
                // Pinned by digest (25.0.5.1_2-jre-resolute, multi-platform index): a moved tag cannot change
                // the image. To refresh: docker buildx imagetools inspect eclipse-temurin:25-jre (Digest line).
                image = "eclipse-temurin:25-jre@sha256:daac5882d913911e9e6a8636545b89fa774963a97a2f18f57825d288246ff15a"
            }
            to {
                image = if (publishing) {
                    "ghcr.io/fg1nc/$repository:${project.version}"
                } else project.name
                if (!publishing) tags = setOf(project.version.toString(), "latest")
            }
            container {
                if (publishing) {
                    labels = mapOf(
                        "org.opencontainers.image.source" to "https://github.com/fg1nc/legio",
                        "org.opencontainers.image.title" to (if (server) "Legio Server" else "Legio Console"),
                        "org.opencontainers.image.description" to (if (server) "Legio distributed data and computing server" else "Legio interactive console"),
                        "org.opencontainers.image.version" to project.version.toString()
                    ) + providers.environmentVariable("GITHUB_SHA").orNull?.let {
                        mapOf("org.opencontainers.image.revision" to it)
                    }.orEmpty()
                }
                // Where to mount JDBC drivers.
                extraClasspath = listOf("/app/drivers/*")
                // Never root: uid and gid 1000, as the Helm chart and the compose file run it. Mounted
                // volumes must be writable by that user (Kubernetes: fsGroup 1000).
                user = "1000:1000"
                // Heap follows the container memory limit; leave room for threads and buffers.
                jvmFlags = listOf("-XX:MaxRAMPercentage=70", "-XX:+ExitOnOutOfMemoryError") +
                    if (server) emptyList() else listOf("--enable-native-access=ALL-UNNAMED")
                // docker logs and Kubernetes keep the logs as text: no ANSI codes in them.
                environment = mapOf("LEGIO_MULTICAST" to "false", "LEGIO_LOG_COLOR" to "never")
            }
        }
    }
}
