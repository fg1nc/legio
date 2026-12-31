plugins { `java-library` }

dependencies {
    testImplementation(project(":legio-testing"))
    testImplementation(project(":legio-query-cache"))
    testRuntimeOnly(project(":legio-query"))
    testRuntimeOnly(project(":legio-persistence"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    api(project(":legio-core"))
}

// A test worker is killed after reserving a message on its own partition.
tasks.test {
    val runtime = sourceSets.test.get().runtimeClasspath
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        listOf("-Dlegio.collections.test.runtime=" + runtime.asPath)
    })
}
