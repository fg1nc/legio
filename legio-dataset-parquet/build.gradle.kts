plugins { `java-library` }

// Dataset sources and sinks for Parquet files, with its own reader and writer (no Parquet library). At run time: legio-core and slf4j, nothing else.
dependencies {
    testRuntimeOnly(project(":legio-dataset"))
    api(project(":legio-dataset-client"))
    implementation(project(":legio-dataset-files"))
    implementation(libs.slf4j.api)

    testImplementation(project(":legio-testing"))
    testImplementation(testFixtures(project(":legio-dataset-client")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(libs.duckdb)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(libs.logback.classic)
}
