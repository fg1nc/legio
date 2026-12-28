plugins { `java-library` }

dependencies {
    runtimeOnly(project(":legio-raft"))
    implementation(project(":legio-core"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
