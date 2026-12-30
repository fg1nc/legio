plugins { `java-library` }

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(project(":legio-persistence"))
    testRuntimeOnly(project(":legio-dataset"))
    testImplementation(project(":legio-testing"))
    api(project(":legio-batch"))
    api(project(":legio-dataset-client"))
    implementation(project(":legio-coordination"))
}
