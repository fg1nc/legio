plugins { `java-library` }

// Dataset sources and sinks for CSV files, read and written by FastCSV (no dependency of its own).
dependencies {
    testRuntimeOnly(project(":legio-dataset"))
    api(project(":legio-dataset-client"))
    implementation(project(":legio-dataset-files"))
    implementation(libs.fastcsv)
    implementation(libs.slf4j.api)

    testImplementation(project(":legio-testing"))
    testImplementation(project(":legio-files"))
    testImplementation(testFixtures(project(":legio-dataset-client")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(libs.logback.classic)
}
