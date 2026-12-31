plugins { `java-library` }

dependencies {
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    api(project(":legio-core"))
}
