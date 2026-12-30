plugins { `java-library` }

// Only the common contract: a view works over a member and over the Nuntius client.
dependencies {
    api(project(":legio-api"))

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
