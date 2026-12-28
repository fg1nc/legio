plugins { `java-library` }

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    api(project(":legio-core"))
    implementation(project(":legio-operations-api"))
    implementation(project(":legio-query"))
}
