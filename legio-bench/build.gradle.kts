plugins { java }

val jmh = sourceSets.create("jmh")
dependencies {
    add(jmh.implementationConfigurationName, project(":legio-dataset"))
    add(jmh.implementationConfigurationName, project(":legio-files"))
    add(jmh.implementationConfigurationName, project(":legio-reports"))
    add(jmh.implementationConfigurationName, project(":legio-otlp"))
    add(jmh.implementationConfigurationName, "org.openjdk.jmh:jmh-core:1.37")
    add(jmh.annotationProcessorConfigurationName, "org.openjdk.jmh:jmh-generator-annprocess:1.37")
}

tasks.register<JavaExec>("jmh") {
    group = "benchmark"
    classpath = jmh.runtimeClasspath
    mainClass.set("org.openjdk.jmh.Main")
    args("-f", "1", "-wi", "2", "-i", "3", "-w", "1s", "-r", "1s", "-jvmArgs", "-Xmx3g")
}

// A change of API that breaks a benchmark shows at the build, not at the next measure.
tasks.check { dependsOn(jmh.classesTaskName) }

// JMH has a dedicated source set and no main classes to distribute.
tasks.jar { enabled = false }

// A single real cluster run, separate from JMH and the test suite.
val ranking = sourceSets.create("ranking")
dependencies {
    add(ranking.implementationConfigurationName, project(":legio-dataset-client"))
    add(ranking.implementationConfigurationName, project(":legio-examples"))
}

tasks.register<JavaExec>("ranking") {
    group = "benchmark"
    description = "Checks the top ten of a million cities in three separate JVMs"
    classpath = ranking.runtimeClasspath
    mainClass.set("io.fginc.legio.bench.Ranking")
    systemProperty("logback.configurationFile", "legio-examples-logback.xml")
    // Also bound the two members started by DemoCluster.
    environment("JDK_JAVA_OPTIONS", "-Xmx2g -XX:ActiveProcessorCount=4")
}

// A JDBC gateway, a CDC collector and a consumer in separate processes on loopback.
val jdbcCdc = sourceSets.create("jdbcCdc")
dependencies {
    for (client in listOf("legio-jdbc", "legio-jdbc-server", "legio-dataset", "legio-stream-client", "legio-testing")) {
        add(jdbcCdc.implementationConfigurationName, project(":$client"))
    }
    add(jdbcCdc.runtimeOnlyConfigurationName, project(":legio-collections"))
}

tasks.register<JavaExec>("jdbcCdc") {
    group = "benchmark"
    description = "Checks JDBC insert throughput and end-to-end CDC latency on three members"
    classpath = jdbcCdc.runtimeClasspath
    mainClass.set("io.fginc.legio.bench.JdbcCdc")
    maxHeapSize = "512m"
    jvmArgs("-XX:ActiveProcessorCount=2")
}
