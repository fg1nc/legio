// Legio beside Hazelcast Community Edition and Caffeine, feature by feature, on JMH: see README.md.
plugins { java }

dependencies {
    implementation(project(":legio-core"))
    runtimeOnly(project(":legio-collections"))
    runtimeOnly(project(":legio-compute"))
    implementation("com.hazelcast:hazelcast:5.7.0")
    implementation(project(":legio-spring-boot-starter"))
    // Spring Boot chooses the versions of Spring and Caffeine, as in an application.
    implementation(platform("org.springframework.boot:spring-boot-dependencies:${libs.versions.spring.boot.get()}"))
    implementation("org.springframework:spring-context-support")
    implementation("com.github.ben-manes.caffeine:caffeine")
    implementation("org.openjdk.jmh:jmh-core:1.37")
    annotationProcessor("org.openjdk.jmh:jmh-generator-annprocess:1.37")
}

tasks.jar { enabled = false }

val revision = providers.exec {
    commandLine("git", "describe", "--always", "--dirty")
    isIgnoreExitValue = true
}.standardOutput.asText.map { "$version, ${it.trim()}" }

/** Two measures at once would disturb each other. */
abstract class Machine : BuildService<BuildServiceParameters.None>
val machine = gradle.sharedServices.registerIfAbsent("benchmarkMachine", Machine::class) { maxParallelUsages = 1 }

fun comparison(family: String, about: String, rival: String) = tasks.register<JavaExec>("benchmark$family") {
    group = "benchmark"
    description = "$about; --args takes JMH's arguments"
    usesService(machine)
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("io.fginc.legio.benchmark.Comparison")
    systemProperty("benchmark.rival", rival)
    systemProperty("benchmark.include", "\\.$family")
    systemProperty("benchmark.results", layout.projectDirectory.dir("results").asFile.path)
    if (providers.gradleProperty("benchmark.quick").isPresent) {
        // Shows that every benchmark runs; the figures mean nothing and stay out of the history.
        systemProperty("benchmark.results", layout.buildDirectory.dir("quick").get().asFile.path)
        systemProperty("benchmark.rounds", "1")
        systemProperty("benchmark.wait", "0")
        args("-wi", "0", "-i", "1", "-r", "500ms", "-p", "bytes=100", "-p", "reads=95", "-p", "outage=KILLED")
    }
    listOf("results", "rounds", "quiet", "wait").forEach { option ->
        providers.gradleProperty("benchmark.$option").orNull?.let { systemProperty("benchmark.$option", it) }
    }
    val measured = revision
    doFirst { systemProperty("benchmark.revision", measured.get()) }
}

val maps = comparison("Map", "Compares the maps with Hazelcast", "HAZELCAST")
val collections = comparison("Collection", "Compares queues, journals, sets, counters and replicated maps with Hazelcast", "HAZELCAST")
val local = comparison("Local", "Compares the Spring cache of a single JVM with Caffeine", "CAFFEINE")

tasks.register<JavaExec>("benchmarkCollectors") {
    group = "benchmark"
    description = "Compares Serial, G1 and ZGC on the data members, at the same rate of operations"
    usesService(machine)
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("io.fginc.legio.benchmark.Collectors")
    // The pauses of the load process would be counted as waits of the members.
    jvmArgs("-Xmx6g", "-XX:+UseZGC")
    systemProperty("benchmark.results", layout.projectDirectory.dir("results").asFile.path)
    providers.gradlePropertiesPrefixedBy("benchmark.").get().forEach { (name, value) -> systemProperty(name, value) }
    providers.gradlePropertiesPrefixedBy("collector.").get().forEach { (name, value) -> systemProperty(name, value) }
    val measured = revision
    doFirst { systemProperty("benchmark.revision", measured.get()) }
}

tasks.register<Sync>("collectorsFiles") {
    description = "The files chart.sh gives to its container"
    into(layout.buildDirectory.dir("collectors"))
    from(sourceSets.main.get().output) { into("classes") }
    from(configurations.runtimeClasspath) { into("lib") }
}

tasks.register("benchmark") {
    group = "benchmark"
    description = "Runs every comparison, one after the other"
    dependsOn(local, maps, collections)
}
