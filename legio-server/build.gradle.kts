plugins {
    application
    `java-library`
    // io.fginc.legio.server.testing: the contract tests of the server extensions, for the ones written elsewhere.
    `java-test-fixtures`
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":legio-batch"))
    implementation(project(":legio-compute"))
    // Runs the workflow files sent to the HTTP API. Small modules, without any library but SnakeYAML Engine.
    implementation(project(":legio-workflow-yaml"))
    runtimeOnly(project(":legio-cp"))
    runtimeOnly(project(":legio-backup"))
    runtimeOnly(project(":legio-collections"))
    implementation(project(":legio-operations-api"))
    implementation(project(":legio-stream-client"))
    implementation(project(":legio-dataset-client"))
    runtimeOnly(project(":legio-dataset"))
    runtimeOnly(project(":legio-stream"))
    implementation(project(":legio-files"))
    runtimeOnly(project(":legio-nearcache"))
    runtimeOnly(project(":legio-crypto"))
    runtimeOnly(project(":legio-persistence"))
    runtimeOnly(project(":legio-trust"))
    runtimeOnly(project(":legio-pem"))
    api(project(":legio-core"))
    implementation(project(":legio-reports"))
    implementation(project(":legio-metrics"))
    implementation(libs.slf4j.api)
    // Logback renders the logs (src/main/resources/logback.xml); the core's System.Logger reaches
    // it through slf4j-jdk-platform-logging.
    implementation(libs.logback.classic)
    runtimeOnly(libs.slf4j.jdk.platform.logging)
    // Maps kept off-heap (LEGIO_OFFHEAP_MAPS): the store, found by the core at run time.
    runtimeOnly(project(":legio-offheap"))
    // The optional JDBC listener plans SQL on the member itself.
    implementation(project(":legio-jdbc-server"))
    testImplementation(project(":legio-jdbc"))
    testImplementation(libs.avatica.core)

    testFixturesApi(platform(libs.junit.bom))
    testFixturesApi(libs.junit.jupiter)

    testImplementation(project(":legio-nuntius"))
    testImplementation(project(":legio-ids"))
    testImplementation(project(":legio-query-cache"))
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(libs.snakeyaml.engine)
    testRuntimeOnly(libs.junit.launcher)
}

application {
    mainClass.set("io.fginc.legio.server.LegioServer")
    // A node out of memory answers its peers at random: stop it, the others take over its partitions.
    applicationDefaultJvmArgs = listOf("-XX:+ExitOnOutOfMemoryError")
}

// The image also holds the modules that stay idle until configured; the archive stays small and takes
// them in its drivers directory.
val imageClasspath = configurations.create("imageClasspath") {
    extendsFrom(configurations.runtimeClasspath.get())
    isCanBeConsumed = false
    attributes {
        val runtime = configurations.runtimeClasspath.get().attributes
        runtime.keySet().forEach { key ->
            @Suppress("UNCHECKED_CAST")
            attribute(key as Attribute<Any>, runtime.getAttribute(key)!!)
        }
    }
}
dependencies { imageClasspath(project(":legio-otlp")) }

jib {
    configurationName.set("imageClasspath")
    container {
        mainClass = "io.fginc.legio.server.LegioServer"
        ports = listOf("5701", "8080")
    }
}

// legio-server with its own Java: packageImage, packageArchive.
apply(from = rootProject.file("gradle/app-package.gradle.kts"))

// Use the distribution's own runtime dependencies. A test-only provider must not mask a missing jar.
val providerSmoke = tasks.register<JavaExec>("providerSmoke") {
    val modules = configurations.runtimeClasspath.get().incoming.artifactView {
        componentFilter {
            (it is ModuleComponentIdentifier && it.group == "info.picocli" && it.module == "picocli") ||
                it is ProjectComponentIdentifier && it.projectPath in setOf(
                ":legio-core", ":legio-raft", ":legio-cp", ":legio-backup", ":legio-collections", ":legio-api", ":legio-operations-api", ":legio-compute", ":legio-query", ":legio-coordination",
                ":legio-dataset", ":legio-dataset-client", ":legio-stream", ":legio-stream-client",
                ":legio-files", ":legio-nearcache", ":legio-crypto", ":legio-persistence", ":legio-trust", ":legio-pem", ":legio-render", ":legio-metrics",
                ":legio-reports"
            )
        }
    }.files
    val source = file("src/smoke/ProviderSmoke.java")
    inputs.files(modules, source)
    mainClass.set(source.absolutePath)
    doFirst {
        jvmArgs("--module-path", modules.asPath, "--add-modules", "io.fginc.legio,io.fginc.legio.operations")
    }
}
tasks.check { dependsOn(providerSmoke) }

// CommunityProcessTest runs real servers on what the distribution holds, without the classes of the tests.
tasks.test {
    val runtime = files(tasks.jar, configurations.runtimeClasspath)
    inputs.files(runtime).withNormalizer(ClasspathNormalizer::class).withPropertyName("serverRuntime")
    inputs.file(rootProject.file("clients/openapi.yaml")).withPathSensitivity(PathSensitivity.NONE)
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        listOf("-Dlegio.server.test.runtime=" + runtime.asPath)
    })
}
