plugins { `java-library` }

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

dependencies {
    api(project(":legio-core"))
    implementation(libs.graalvm.polyglot)
    runtimeOnly(libs.graalvm.python)
}
