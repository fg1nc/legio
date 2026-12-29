import com.github.gradle.node.npm.task.NpmTask

plugins {
    application
    alias(libs.plugins.jib)
    alias(libs.plugins.node)
}

dependencies {
    runtimeOnly(project(":legio-cp"))
    runtimeOnly(project(":legio-backup"))
    implementation(project(":legio-collections"))
    implementation(project(":legio-operations-api"))
    runtimeOnly(project(":legio-dataset"))
    implementation(project(":legio-files"))
    runtimeOnly(project(":legio-nearcache"))
    runtimeOnly(project(":legio-crypto"))
    runtimeOnly(project(":legio-persistence"))
    runtimeOnly(project(":legio-trust"))
    runtimeOnly(project(":legio-pem"))
    implementation(project(":legio-core"))
    implementation(project(":legio-cli"))
    implementation(project(":legio-reports"))
    // SQL Studio. Calcite, which plans its queries, is most of the size of the console.
    implementation(project(":legio-sql"))
    implementation(project(":legio-dataset-parquet"))
    implementation(project(":legio-dataset-jdbc"))
    // Logs through Logback, set up in code (ConsoleLogs): a file, and the screen above the prompt.
    implementation(libs.slf4j.api)
    implementation(libs.logback.classic)
    runtimeOnly(libs.slf4j.jdk.platform.logging)
    // picocli-shell-jline3 requires the single JPMS module org.jline.
    implementation(libs.picocli)
    implementation(libs.picocli.shell.jline3)
    implementation("org.jline:jline:${libs.versions.jline.get()}")
}

// SQL Studio, a React module of the page: npm installs the versions of package-lock.json, tsc checks the types, Vite bundles
// it with Monaco, its editor. The page loads everything from the console, never from the Internet.
val web = layout.projectDirectory.dir("src/main/web")
node {
    download = true
    version = libs.versions.nodejs.get()
    nodeProjectDir = web
    npmInstallCommand = "ci"
}
val buildStudio = tasks.register<NpmTask>("buildStudio") {
    description = "Builds SQL Studio, the React module of the page"
    dependsOn(tasks.npmInstall)
    args = listOf("run", "build")
    inputs.dir(web.dir("src")).withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.files(web.file("package.json"), web.file("package-lock.json"), web.file("tsconfig.json"), web.file("vite.config.ts"))
        .withPathSensitivity(PathSensitivity.RELATIVE)
    outputs.dir(layout.buildDirectory.dir("web/studio"))
    outputs.cacheIf { true }
}
tasks.processResources {
    into("io/fginc/legio/console/ui/studio") {
        from(buildStudio)
        // The code that Monaco itself includes.
        from(web.file("node_modules/monaco-editor/ThirdPartyNotices.txt")) { rename { "monaco-notices.txt" } }
    }
}

application {
    mainClass.set("io.fginc.legio.console.LegioConsole")
    applicationName = "legio-console"
    // JLine's FFM provider calls native functions of the C library: without this flag Java prints a
    // warning at the first call.
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}

// `./gradlew console` (or `:legio-console:run`): commands come from Gradle's standard input, a pipe, so
// the console reads plain lines (no line editing; the installDist script has it). It runs in the
// directory Gradle was started from: legio-console.log and relative upload/download paths land there.
tasks.named<JavaExec>("run") {
    standardInput = System.`in`
    workingDir = gradle.startParameter.currentDir
}

dependencies {
    testImplementation(project(":legio-server"))
    testImplementation(project(":legio-testing"))
    // Reuse the core tests' LinkCutter on the TCP transport.
    testImplementation(project(":legio-core", "testOutput"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(libs.h2)
    testRuntimeOnly(libs.postgresql)
    testRuntimeOnly(libs.junit.launcher)
}

// ServerMemberTest runs a real legio-server in a JVM of its own, on this class path: a data member
// without the console's classes, like the one the console meets on a network.
val serverRuntime = configurations.create("serverRuntime") {
    isCanBeConsumed = false
    isCanBeResolved = true
}
dependencies {
    serverRuntime(project(":legio-server"))
}
tasks.test {
    inputs.files(serverRuntime).withNormalizer(ClasspathNormalizer::class).withPropertyName("serverRuntime")
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        listOf("-Dlegio.console.test.server-classpath=" + serverRuntime.asPath)
    })
}

// legio-console with its own Java: packageImage, packageArchive.
apply(from = rootProject.file("gradle/app-package.gradle.kts"))

jib {
    container {
        mainClass = application.mainClass.get()
        workingDirectory = "/tmp"
        ports = listOf("5702", "18080")
        args = listOf("--ui", "--no-browser", "--ui-bind", "0.0.0.0", "--ui-port", "18080", "--port=5702")
    }
}
