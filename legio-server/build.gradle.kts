plugins {
    application
    `java-library`
    // io.fginc.legio.server.testing: the contract tests of the server extensions, for the ones written elsewhere.
    `java-test-fixtures`
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":legio-batch"))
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
    // Runs the queries of SQL Studio (legio-console), which plans them: no need for Calcite here.
    runtimeOnly(project(":legio-sql")) { exclude(group = "org.apache.calcite") }

    testFixturesApi(platform(libs.junit.bom))
    testFixturesApi(libs.junit.jupiter)

    testImplementation(project(":legio-nuntius"))
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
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

val githubRelease = providers.gradleProperty("githubRelease").orNull == "true"

jib {
    configurationName.set("imageClasspath")
    from {
        if (githubRelease) {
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
        image = if (githubRelease) {
            "ghcr.io/fg1nc/legio-server:${project.version}"
        } else "legio-server"
        if (!githubRelease) tags = setOf(project.version.toString(), "latest")
    }
    container {
        if (githubRelease) {
            labels = mapOf(
                "org.opencontainers.image.source" to "https://github.com/fg1nc/legio",
                "org.opencontainers.image.title" to "Legio Server",
                "org.opencontainers.image.description" to "Legio distributed data and computing server",
                "org.opencontainers.image.version" to project.version.toString()
            ) + providers.environmentVariable("GITHUB_SHA").orNull?.let {
                mapOf("org.opencontainers.image.revision" to it)
            }.orEmpty()
        }
        mainClass = "io.fginc.legio.server.LegioServer"
        // Where to mount JDBC drivers.
        extraClasspath = listOf("/app/drivers/*")
        // Never root: uid and gid 1000, as the Helm chart and the compose file run it. Mounted
        // volumes must be writable by that user (Kubernetes: fsGroup 1000).
        user = "1000:1000"
        ports = listOf("5701", "8080")
        // Heap follows the container memory limit; leave room for threads and buffers.
        jvmFlags = listOf("-XX:MaxRAMPercentage=70", "-XX:+ExitOnOutOfMemoryError")
        // docker logs and Kubernetes keep the logs as text: no ANSI codes in them.
        environment = mapOf("LEGIO_MULTICAST" to "false", "LEGIO_LOG_COLOR" to "never")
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
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        listOf("-Dlegio.server.test.runtime=" + runtime.asPath)
    })
}
