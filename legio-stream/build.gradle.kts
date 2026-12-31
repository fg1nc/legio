plugins { `java-library` }

dependencies {
    implementation(project(":legio-operations-api"))
    api(project(":legio-stream-client"))
    testImplementation(project(":legio-testing"))
    testRuntimeOnly(project(":legio-collections"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    api(project(":legio-core"))
    implementation(project(":legio-compute"))
    implementation(project(":legio-coordination"))
}
