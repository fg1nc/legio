plugins {
    `java-library`
    `java-test-fixtures`
}

dependencies {
    api(project(":legio-operations-api"))
    testFixturesImplementation(platform(libs.junit.bom))
    testFixturesImplementation(libs.junit.jupiter)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

// Only the transport needs Java 21 APIs. Both implementations have the same package-private surface.
val compileJava21 = tasks.register<JavaCompile>("compileJava21") {
    source("src/java21/java")
    classpath = files()
    options.release.set(21)
    destinationDirectory.set(layout.buildDirectory.dir("classes/java/java21"))
}

tasks.jar {
    manifest.attributes("Multi-Release" to "true")
    from(compileJava21.flatMap { it.destinationDirectory }) { into("META-INF/versions/21") }
}

tasks.named<Jar>("sourcesJar") {
    from("src/java21/java") { into("META-INF/versions/21") }
}

// Exercise the packaged multi-release JAR on the actual test JVM.
tasks.test {
    classpath = files(tasks.jar) + classpath
}

// The loopback server belongs only to framework integration tests.
(components["java"] as AdhocComponentWithVariants).apply {
    withVariantsFromConfiguration(configurations["testFixturesApiElements"]) { skip() }
    withVariantsFromConfiguration(configurations["testFixturesRuntimeElements"]) { skip() }
}
