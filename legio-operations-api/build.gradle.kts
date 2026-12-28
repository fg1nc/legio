plugins { `java-library` }

dependencies {
    api(project(":legio-api"))

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

// The build time shown by `--version`, the same as in the core's jar. In the jar only, not in the classes.
tasks.jar {
    dependsOn(":legio-core:buildTime")
    from(rootProject.file("legio-core/build/build-time/build.properties")) { into("io/fginc/legio/operations") }
}
