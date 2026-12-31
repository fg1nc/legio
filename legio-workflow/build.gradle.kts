plugins { `java-library` }

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(project(":legio-persistence"))
    testRuntimeOnly(project(":legio-backup"))
    testRuntimeOnly(project(":legio-dataset"))
    testImplementation(project(":legio-testing"))
    testImplementation(project(":legio-dataset-csv"))
    testImplementation(project(":legio-dataset-jdbc"))
    testRuntimeOnly(libs.h2)
    api(project(":legio-batch"))
    api(project(":legio-dataset-client"))
    implementation(project(":legio-coordination"))
}
