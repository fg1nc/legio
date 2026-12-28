plugins { `java-library` }

dependencies {
    compileOnly(project(":legio-compute"))
    testImplementation(project(":legio-batch"))
    testImplementation(project(":legio-compute"))
    testImplementation(project(":legio-testing"))
    implementation(project(":legio-operations-api"))
    implementation(project(":legio-dataset-client"))
    implementation(project(":legio-files"))
    runtimeOnly(project(":legio-render"))
    testRuntimeOnly(project(":legio-stream-client"))
    api(project(":legio-core"))
    // The options of the launchers and their help.
    implementation(libs.picocli)
    implementation(project(":legio-metrics"))

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
