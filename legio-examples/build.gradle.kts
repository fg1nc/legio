import java.util.jar.Attributes
import java.util.jar.JarEntry
import java.util.jar.JarFile
import java.util.jar.JarOutputStream
import java.util.jar.Manifest

plugins {
    application
}

// legio-server, on the classpath, brings its own logback.xml: the demos name theirs.
val logbackConfiguration = "logback.configurationFile=legio-examples-logback.xml"

// One short runnable demo per key feature of Legio, on the public API only. Each demo starts its own
// nodes in this JVM, on free ports of 127.0.0.1, and stops them. See docs/examples/demos.md.
dependencies {
    implementation(project(":legio-query"))
    implementation(project(":legio-batch"))
    implementation(project(":legio-workflow"))
    implementation(project(":legio-workflow-yaml"))
    runtimeOnly(project(":legio-cp"))
    runtimeOnly(project(":legio-backup"))
    runtimeOnly(project(":legio-collections"))
    implementation(project(":legio-stream-client"))
    runtimeOnly(project(":legio-dataset"))
    runtimeOnly(project(":legio-stream"))
    implementation(project(":legio-files"))
    runtimeOnly(project(":legio-nearcache"))
    runtimeOnly(project(":legio-crypto"))
    runtimeOnly(project(":legio-persistence"))
    implementation(project(":legio-core"))
    implementation(project(":legio-metrics"))
    implementation(project(":legio-otel"))
    implementation(libs.opentelemetry.sdk.testing)
    implementation(project(":legio-python"))
    implementation(project(":legio-server"))
    implementation(project(":legio-nuntius"))
    implementation(project(":legio-cli"))
    // JSON in the local demo gallery. Already shipped with legio-cli.
    implementation(libs.gson)
    // The CLI's JPMS descriptor requires transitive org.jline and supplies it at runtime.
    compileOnly("org.jline:jline:${libs.versions.jline.get()}")
    implementation(project(":legio-dataset-csv"))
    implementation(project(":legio-dataset-jdbc"))
    implementation(project(":legio-dataset-parquet"))
    // The sql-parquet demo; brings Calcite, about 29 MB.
    implementation(project(":legio-sql"))
    // Spring's cache on Legio (spring-cache demo).
    implementation(project(":legio-spring-boot-starter"))
    // the jcache demo: Legio behind javax.cache
    implementation(project(":legio-jcache"))
    // Every line the demos print, results included, goes through slf4j to Logback
    // (legio-examples-logback.xml), like the core's own logs (slf4j-jdk-platform-logging).
    implementation(libs.slf4j.api)
    // The MapStore and Dataset I/O demos use an in-memory H2 database.
    implementation(libs.h2)
    runtimeOnly(libs.logback.classic)
    runtimeOnly(libs.slf4j.jdk.platform.logging)
    // The offheap demo's store, found by the core at run time.
    runtimeOnly(project(":legio-offheap"))

    testImplementation(project(":legio-testing"))
    testImplementation(testFixtures(project(":legio-server")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(libs.logback.classic) // DemosTest reads what the demos show
    testRuntimeOnly(libs.junit.launcher)
}

application {
    mainClass.set("io.fginc.legio.examples.Demos")
    // installDist script: legio-demo [<name>|all], linked on the PATH by ./gradlew devInstall.
    applicationName = "legio-demo"
    applicationDefaultJvmArgs = listOf("-D$logbackConfiguration")
}

// The demos run on the class path, also when an IDE runs a main() through Gradle. IntelliJ names the
// main module, and passes the whole class path as --module-path. Neither works: Calcite's jars have no
// module name, so Gradle leaves them where io.fginc.legio.sql cannot read them, and the class path holds
// files that are not modules (the .pom of python-community). IntelliJ adds its arguments after
// configureEach has run, hence doFirst.
tasks.withType<JavaExec>().configureEach {
    modularity.inferModulePath.set(false)
    doFirst {
        (this as JavaExec).jvmArgumentProviders.removeIf { "--module-path" in it.asArguments() }
    }
}

// ./gradlew :legio-examples:run lists the demos; -Pdemo=<name> runs one, -Pdemo=all runs them all.
// The nodes' logs show warnings and errors only; -Plogs=info shows every record.
tasks.named<JavaExec>("run") {
    providers.gradleProperty("demo").orNull?.let { args(it) }
    providers.gradleProperty("logs").orNull?.let { systemProperty("legio.examples.logs", it) }
    // -Pserve=600 keeps the web pages of the web-console and workflow-yaml demos open for 600 seconds.
    providers.gradleProperty("serve").orNull?.let { systemProperty("legio.examples.serve", it) }
    // -Pfile=<path> runs your own file with the workflow-yaml demo, and -Pvalues=day=2026-12-31,b=2 gives its
    // parameters.
    providers.gradleProperty("file").orNull?.let {
        systemProperty("legio.examples.file", rootProject.file(it).absolutePath)
    }
    providers.gradleProperty("values").orNull?.let { systemProperty("legio.examples.values", it) }
}

tasks.register<JavaExec>("demoWeb") {
    group = "application"
    description = "Serves the demo gallery on 127.0.0.1"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set(application.mainClass)
    jvmArgs(application.applicationDefaultJvmArgs)
    args("--web")
}

tasks.test {
    jvmArgs("-D$logbackConfiguration")
    // The demos open real sockets and wait on the cluster: one JVM at a time keeps them stable.
    inputs.property("python", providers.environmentVariable("LEGIO_PYTHON").orElse(""))
    maxParallelForks = 1
}

// Class files to ship to the cluster, deliberately absent from the application classpath.
val payload = sourceSets.create("payload")
dependencies {
    add(payload.implementationConfigurationName, project(":legio-core"))
    add(payload.implementationConfigurationName, project(":legio-batch"))
}
tasks.processResources {
    // The demo table the gallery shows: one row per demo of Demos.ALL.
    from(rootProject.file("docs/examples/demos.fr.md")) { into("gallery") }
    from("src/main/java/io/fginc/legio/examples") {
        include("*/*.java")
        into("gallery/sources")
    }
    from(payload.output.classesDirs) { into("bundles") }
}

// cache-api (javax.cache, needed by the jcache demo) has neither module-info nor
// Automatic-Module-Name: Gradle would leave it on the class path, where io.fginc.legio.jcache, which
// requires it, cannot read it. This transform gives the jar the name its file gives it, cache.api,
// so that it goes on the module path; every other jar is passed as is.
abstract class NameCacheApiModule : TransformAction<TransformParameters.None> {
    @get:InputArtifact
    abstract val input: Provider<FileSystemLocation>

    override fun transform(outputs: TransformOutputs) {
        val jar = input.get().asFile
        if (!jar.name.startsWith("cache-api-")) {
            outputs.file(jar)
            return
        }
        val named = outputs.file(jar.nameWithoutExtension + "-named.jar")
        JarFile(jar).use { source ->
            val manifest = Manifest(source.manifest ?: Manifest())
            manifest.mainAttributes.putIfAbsent(Attributes.Name.MANIFEST_VERSION, "1.0")
            manifest.mainAttributes.putValue("Automatic-Module-Name", "cache.api")
            JarOutputStream(named.outputStream(), manifest).use { target ->
                for (entry in source.entries()) {
                    if (entry.name.equals("META-INF/MANIFEST.MF", ignoreCase = true)) continue
                    target.putNextEntry(JarEntry(entry.name))
                    source.getInputStream(entry).use { it.copyTo(target) }
                    target.closeEntry()
                }
            }
        }
    }
}
val moduleNamed = Attribute.of("io.fginc.legio.moduleNamed", Boolean::class.javaObjectType)
dependencies {
    attributesSchema { attribute(moduleNamed) }
    artifactTypes.getByName("jar") { attributes.attribute(moduleNamed, false) }
    registerTransform(NameCacheApiModule::class) {
        from.attribute(moduleNamed, false).attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, "jar")
        to.attribute(moduleNamed, true).attribute(ArtifactTypeDefinition.ARTIFACT_TYPE_ATTRIBUTE, "jar")
    }
}
listOf("compileClasspath", "runtimeClasspath", "testCompileClasspath", "testRuntimeClasspath").forEach {
    configurations.named(it) { attributes.attribute(moduleNamed, true) }
}
