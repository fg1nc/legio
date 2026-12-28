plugins { `java-library` }

dependencies {
    implementation(project(":legio-core"))
    implementation(project(":legio-metrics"))
    implementation(project(":legio-otel"))
    // The SPI of the launchers.
    implementation(project(":legio-reports"))
    implementation(libs.logback.classic)
    implementation(libs.opentelemetry.sdk.autoconfigure)
    implementation(libs.opentelemetry.exporter.otlp) {
        // OkHttp brings Kotlin, 3 MB: the JDK's client is enough for OTLP over HTTP.
        exclude(module = "opentelemetry-exporter-sender-okhttp")
    }
    // The status of a refused request.
    implementation(libs.opentelemetry.exporter.common)
    runtimeOnly(libs.opentelemetry.exporter.sender.jdk)

    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(libs.opentelemetry.sdk.testing)
    testImplementation(libs.archunit.junit5)
}

// What legio-server does not have already, to unpack into its `drivers` directory.
tasks.register<Zip>("driversArchive") {
    group = "distribution"
    description = "The jars to copy into the drivers directory of legio-server"
    archiveClassifier.set("drivers")
    from(tasks.jar)
    from(configurations.runtimeClasspath.map { files ->
        files.filter { it.name.startsWith("opentelemetry-") || it.name.startsWith("legio-otel-") }
    })
}
