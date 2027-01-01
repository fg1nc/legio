plugins { `java-library` }

// Workflows described in YAML files. SnakeYAML Engine, without dependencies of its own, gives the lines of
// what it reads; the formulas are parsed here.
dependencies {
    api(project(":legio-workflow"))
    implementation(project(":legio-dataset-csv"))
    implementation(project(":legio-dataset-parquet"))
    implementation(project(":legio-dataset-jdbc"))
    implementation(libs.snakeyaml.engine)
    implementation(libs.slf4j.api)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(project(":legio-testing"))
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(libs.h2)
    testRuntimeOnly(project(":legio-persistence"))
    testRuntimeOnly(project(":legio-crypto"))
    testRuntimeOnly(project(":legio-dataset"))
}
