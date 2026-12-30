plugins {
    `java-library`
    // Test fixtures: io.fginc.legio.dataset.testing, the contract tests of the sinks that a write can
    // reach twice, for the connectors of the other modules and of applications.
    `java-test-fixtures`
}

dependencies {
    api(project(":legio-core"))
    testFixturesApi(platform(libs.junit.bom))
    testFixturesApi(libs.junit.jupiter)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
