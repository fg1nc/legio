plugins { `java-library` }

dependencies {
    api(project(":legio-core"))
    api(libs.opentelemetry.api)

    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(libs.opentelemetry.sdk.testing)
}
