plugins {
    application
    alias(libs.plugins.graalvm.native)
}

// HTTP, JSON reports and line editing only: the native command never starts a cluster node.
dependencies {
    implementation(project(":legio-operations-api"))
    runtimeOnly(project(":legio-render"))
    implementation(project(":legio-nuntius"))
    implementation(libs.gson)
    implementation(libs.picocli)
    implementation("org.jline:jline:${libs.versions.jline.get()}")

    // The tests run the command against a real node and its HTTP API in this JVM.
    testImplementation(project(":legio-core"))
    testImplementation(project(":legio-files"))
    testImplementation(project(":legio-server"))
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

application {
    mainClass.set("io.fginc.legio.cli.LegioCli")
    // installDist script: build/install/legio/bin/legio, linked on the PATH by ./gradlew devInstall.
    applicationName = "legio"
    // The FFM terminal provider calls the C library.
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}

tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}

// The version printed by `legio --version`, compiled in as a constant: a native executable has no
// jar manifest, and a constant needs no resource metadata.
val generateVersion = tasks.register("generateVersion") {
    val version = project.version.toString()
    val dir = layout.buildDirectory.dir("generated/sources/version/java/main")
    inputs.property("version", version)
    outputs.dir(dir)
    doLast {
        val file = dir.get().file("io/fginc/legio/cli/BuildInfo.java").asFile
        file.parentFile.mkdirs()
        file.writeText(
            """
            |package io.fginc.legio.cli;
            |
            |/** Facts fixed when the command was built. */
            |final class BuildInfo {
            |    /** The Legio version, such as {@code 0.1.0}. */
            |    static final String VERSION = "$version";
            |
            |    private BuildInfo() {}
            |}
            |""".trimMargin()
        )
    }
}
sourceSets.main { java.srcDir(generateVersion) }

// Native executable, opt-in: `./gradlew :legio-cli:nativeCompile` with GRAALVM_HOME (or JAVA_HOME)
// pointing at a GraalVM that has native-image; Gradle itself may run on any JDK 25+. The ordinary
// build never runs native-image. JLine ships its terminal providers’ reflection, resource and FFM
// metadata in its own jar.
graalvmNative {
    toolchainDetection.set(false)
    testSupport.set(false)
    metadataRepository { enabled.set(false) }
    binaries.named("main") {
        imageName.set("legio")
        mainClass.set("io.fginc.legio.cli.LegioCli")
        // Runs on every CPU of its architecture: the default on x86-64 needs a recent (x86-64-v3) one.
        buildArgs.addAll("-march=compatibility", "--enable-native-access=ALL-UNNAMED")
    }
}
