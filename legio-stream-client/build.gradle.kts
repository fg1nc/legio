plugins { `java-library` }

dependencies {
    api(project(":legio-core"))
    testImplementation(project(":legio-testing"))
    testRuntimeOnly(project(":legio-collections"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
