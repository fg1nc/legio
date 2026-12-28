plugins { `java-library` }

dependencies {
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(project(":legio-persistence"))
    testRuntimeOnly(project(":legio-backup"))
    testImplementation(project(":legio-metrics"))
    api(project(":legio-core"))
    api(project(":legio-operations-api"))
    implementation(project(":legio-compute"))
    implementation(project(":legio-coordination"))
    // Loaded by legio-metrics alone, when it is there.
    compileOnly(project(":legio-metrics"))
}
