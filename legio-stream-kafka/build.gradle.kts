plugins { `java-library` }

// The Gradle metadata of Kafka's test kit asks for kafka-clients' test fixtures, which Kafka does
// not publish; its Maven POM does not. This module reads POMs only.
repositories.withType<MavenArtifactRepository>().configureEach {
    metadataSources {
        mavenPom()
        artifact()
        ignoreGradleMetadataRedirection()
    }
}

// Stream sources and sinks for Kafka topics. The tests start an embedded Kafka broker (KRaft).
dependencies {
    api(project(":legio-stream-client"))
    testRuntimeOnly(project(":legio-stream"))
    api(libs.kafka.clients)
    // Keep the patched codecs as direct runtime dependencies in the published Maven POM too.
    runtimeOnly(libs.lz4.java)
    runtimeOnly(libs.snappy.java)
    implementation(libs.slf4j.api)

    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(libs.kafka.test.common.runtime)
    testImplementation(variantOf(libs.kafka.clients) { classifier("test-fixtures") }) // the test kit's TestUtils
    testRuntimeOnly(libs.bouncycastle.pkix) // and their certificates
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(libs.logback.classic)
}

// kafka-clients has no module-info and no Automatic-Module-Name, so Gradle would leave it on the
// class path, where module io.fginc.legio.stream.kafka cannot read it. The main classes are compiled with
// the whole class path as module path instead: kafka-clients is then the automatic module
// kafka.clients, named after its jar, which this module requires on purpose.
tasks.named<JavaCompile>("compileJava") {
    modularity.inferModulePath.set(false)
    val dependencies = classpath
    inputs.files(dependencies).withNormalizer(ClasspathNormalizer::class)
    options.compilerArgumentProviders.add(CommandLineArgumentProvider { listOf("--module-path", dependencies.asPath) })
    classpath = files()
}
tasks.named<Javadoc>("javadoc") {
    modularity.inferModulePath.set(false)
    val dependencies = classpath
    doFirst {
        options.modulePath = dependencies.files.toList()
        classpath = files()
    }
}

tasks.test {
    // The embedded broker takes the test JVM's ports and disk: one JVM at a time.
    maxParallelForks = 1
}
