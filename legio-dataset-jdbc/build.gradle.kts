plugins { `java-library` }

// Dataset sources and sinks for database tables through JDBC (java.sql only). At run time: legio-core and slf4j, nothing else.
dependencies {
    testRuntimeOnly(project(":legio-dataset"))
    api(project(":legio-dataset-client"))
    implementation(libs.slf4j.api)

    testImplementation(project(":legio-testing"))
    testImplementation(testFixtures(project(":legio-dataset-client")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(libs.h2)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(libs.logback.classic)
    testRuntimeOnly(libs.postgresql)
}

tasks.test {
    // An H2-only result cannot stand in for a live PostgreSQL run. Keep the JDBC URL out of cache keys.
    if (providers.environmentVariable("LEGIO_TEST_POSTGRESQL").isPresent) {
        doNotTrackState("Tests also depend on an external PostgreSQL server")
    }
}
