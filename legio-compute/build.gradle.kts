plugins { `java-library` }

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(project(":legio-testing"))
    testImplementation(project(":legio-metrics"))
    api(project(":legio-core"))
    implementation(project(":legio-operations-api"))
    implementation(project(":legio-query"))
    // Loaded by legio-metrics alone, when it is there.
    compileOnly(project(":legio-metrics"))
}
