plugins { `java-library` }

// Off-heap partition store on the Foreign Function & Memory API (java.lang.foreign). Optional: an
// application adds this module only when it keeps maps off-heap.

dependencies {
    testRuntimeOnly(project(":legio-persistence"))
    testRuntimeOnly(project(":legio-collections"))
    testRuntimeOnly(project(":legio-dataset"))
    api(project(":legio-core"))
    testImplementation(testFixtures(project(":legio-core")))
    testImplementation(project(":legio-testing"))
    // The simulated cluster of the core's tests, run on this store.
    testImplementation(project(":legio-core", "testOutput"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

tasks.test {
    // The simulated scenarios run in simTest.
    filter { excludeTestsMatching("*SimulationTest") }
}

// The simulated cluster of the core on this store, like :legio-core:simTest: -Dlegio.sim.seeds=N runs N
// seeds (default 5) from -Dlegio.sim.firstSeed=F (default 1), -Dlegio.sim.seed=S replays one.
val simTest = tasks.register<Test>("simTest") {
    description = "Runs the simulated scenarios on the off-heap store."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter { includeTestsMatching("*SimulationTest") }
    shouldRunAfter(tasks.test)
    for (key in listOf("legio.sim.seeds", "legio.sim.firstSeed", "legio.sim.seed")) {
        providers.systemProperty(key).orNull?.let {
            systemProperty(key, it)
            inputs.property(key, it)
        }
    }
}
tasks.check { dependsOn(simTest) }

// Benchmark of the store against the heap store (not part of the build):
// ./gradlew :legio-offheap:bench -Pstore=offheap -Pentries=5000000 -PvalueBytes=128 -Pseconds=30 -Pthreads=4 -Pheap=6g
val bench: SourceSet = sourceSets.create("bench") {
    compileClasspath += sourceSets.main.get().output + configurations.runtimeClasspath.get()
    runtimeClasspath += output + compileClasspath
}
tasks.register<JavaExec>("bench") {
    group = "benchmark"
    description = "Off-heap store against the heap store: throughput, memory per entry, GC pauses."
    classpath = bench.runtimeClasspath
    mainClass.set("io.fginc.legio.offheap.bench.StoreBench")
    val store = providers.gradleProperty("store").getOrElse("offheap")
    args(
        store,
        providers.gradleProperty("entries").getOrElse("5000000"),
        providers.gradleProperty("valueBytes").getOrElse("128"),
        providers.gradleProperty("seconds").getOrElse("30"),
        providers.gradleProperty("threads").getOrElse("4"),
    )
    val heap = providers.gradleProperty("heap").getOrElse("6g")
    jvmArgs("-Xms$heap", "-Xmx$heap", "-XX:+UseG1GC", "-Xlog:gc:file=${layout.buildDirectory.get().asFile}/bench-$store-gc.log")
}
