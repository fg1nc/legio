import java.time.Instant

plugins {
    `java-library`
    // Test fixtures: io.fginc.legio.testing, the contract tests of the extension points, for the stores of
    // the other modules and of applications.
    `java-test-fixtures`
}

// Published as io.fginc.legio:legio. Only the portable Legio API accompanies the engine.
base {
    archivesName.set("legio")
}

dependencies {
    testRuntimeOnly(project(":legio-persistence"))
    testImplementation(project(":legio-query"))
    testImplementation(project(":legio-query-cache"))
    testImplementation(project(":legio-cp"))
    testImplementation(project(":legio-raft"))
    testImplementation(project(":legio-backup"))
    testRuntimeOnly(project(":legio-collections"))
    testRuntimeOnly(project(":legio-reports"))
    testRuntimeOnly(project(":legio-nearcache"))
    testRuntimeOnly(project(":legio-service-test"))
    testRuntimeOnly(project(":legio-crypto"))
    testRuntimeOnly(project(":legio-trust"))
    testRuntimeOnly(project(":legio-pem"))
    api(project(":legio-api"))
    testFixturesApi(platform(libs.junit.bom))
    testFixturesApi(libs.junit.jupiter)
    testImplementation(project(":legio-testing"))
    testImplementation(project(":legio-compute"))
    testImplementation(project(":legio-dataset"))
    testImplementation(project(":legio-stream"))
    testImplementation(project(":legio-files"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testRuntimeOnly(libs.junit.launcher)
}

// The build time shown by the start banner. Written again only when the main sources or the build files of
// any module change, so that a build with nothing to do stays up to date. In the jar only, not in the classes.
val buildTime = tasks.register("buildTime") {
    val sources = fileTree(rootDir) {
        include("*/src/main/**", "*.gradle.kts", "*/*.gradle.kts", "gradle/*", "gradle.properties")
        // Written by npm, during the build.
        exclude("*/src/main/web/node_modules")
    }
    inputs.files(sources).withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.property("version", project.version.toString())
    val file = layout.buildDirectory.file("build-time/build.properties")
    outputs.file(file)
    doLast { file.get().asFile.writeText("time=${Instant.now()}\n") }
}

tasks.jar {
    from(buildTime) { into("io/fginc/legio/internal/node") }
    manifest {
        attributes("Implementation-Title" to "Legio", "Implementation-Version" to project.version)
    }
}

tasks.test {
    // Cluster tests open real sockets and use timing: a second JVM only from eight processors
    // up, so that the 4-vCPU CI runners keep one.
    maxParallelForks = if (Runtime.getRuntime().availableProcessors() >= 8) 2 else 1
    // The simulated scenarios run in simTest.
    filter { excludeTestsMatching("io.fginc.legio.sim.*") }
}

// Simulated scenarios: -Dlegio.sim.seeds=N runs N seeds each, from -Dlegio.sim.firstSeed=F (default 1);
// -Dlegio.sim.seed=S replays one seed.
// They run on a simulated network, scheduler and clock, so several JVMs can run them side by side.
val simTest = tasks.register<Test>("simTest") {
    description = "Runs the simulated scenarios (io.fginc.legio.sim), in several JVMs."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter { includeTestsMatching("io.fginc.legio.sim.*") }
    maxParallelForks = Runtime.getRuntime().availableProcessors().coerceIn(1, 4)
    shouldRunAfter(tasks.test)
    for (key in listOf("legio.sim.seeds", "legio.sim.firstSeed", "legio.sim.seed")) {
        providers.systemProperty(key).orNull?.let {
            systemProperty(key, it)
            inputs.property(key, it)
        }
    }
}
tasks.check { dependsOn(simTest) }

// Exercise the actual modular jar from outside the module. Unit tests stay on the
// classpath so ArchUnit and package-private tests can inspect the implementation.
val moduleSmoke = tasks.register<JavaExec>("moduleSmoke") {
    dependsOn(tasks.jar)
    val jar = tasks.jar.flatMap { it.archiveFile }
    val modules = files(jar, configurations.runtimeClasspath)
    inputs.files(modules)
    mainClass.set(file("src/smoke/ModuleSmoke.java").absolutePath)
    doFirst {
        jvmArgs("--module-path", modules.asPath, "--add-modules", "io.fginc.legio")
    }
}
tasks.check { dependsOn(moduleSmoke) }

// The core's test classes as a jar, for the tests of the modules that plug into the core: they run
// the simulated cluster (io.fginc.legio.sim) on their own extension. Not published.
val testJar = tasks.register<Jar>("testJar") {
    archiveClassifier.set("tests")
    from(sourceSets.test.get().output)
}
configurations.create("testOutput") {
    isCanBeConsumed = true
    isCanBeResolved = false
    outgoing.capability("io.fginc.legio:legio-core-tests:${project.version}")
}
artifacts.add("testOutput", testJar)
