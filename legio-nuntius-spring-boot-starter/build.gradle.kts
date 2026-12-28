plugins { `java-library` }

dependencies {
    api(project(":legio-nuntius"))
    api(libs.spring.boot.starter)

    testImplementation(testFixtures(project(":legio-nuntius")))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}
