plugins { `java-library` }

dependencies {
    runtimeOnly(project(":legio-raft"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    api(project(":legio-core"))
}
