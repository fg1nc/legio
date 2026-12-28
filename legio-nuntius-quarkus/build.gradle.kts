plugins { `java-library` }

dependencies {
    api(project(":legio-nuntius"))
    compileOnly(platform(libs.quarkus.bom))
    compileOnly(libs.quarkus.arc)
    compileOnly(libs.microprofile.config)
    testImplementation(platform(libs.quarkus.bom))
    testImplementation(libs.quarkus.component.test)

    testImplementation(testFixtures(project(":legio-nuntius")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
