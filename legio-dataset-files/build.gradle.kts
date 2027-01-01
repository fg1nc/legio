plugins { `java-library` }

// What the file connectors of the datasets share. The JDK only: neither the core nor a file format.
dependencies {
    testImplementation(testFixtures(project(":legio-dataset-client")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
