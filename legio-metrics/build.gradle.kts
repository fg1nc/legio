plugins { `java-library` }

dependencies {
    testRuntimeOnly(project(":legio-persistence"))
    testImplementation(project(":legio-files"))
    api(project(":legio-core"))
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    // The off-heap store, found by the core at run time.
    testRuntimeOnly(project(":legio-offheap"))
}

