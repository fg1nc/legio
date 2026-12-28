plugins { `java-library` }

dependencies {
    testImplementation(project(":legio-operations-api"))
    runtimeOnly(project(":legio-nearcache"))
    api(project(":legio-core"))
    api(libs.spring.boot.starter)
    annotationProcessor(libs.spring.boot.configuration.processor)
    // Cache metrics, bound only when the application has Spring Boot's cache module and Micrometer.
    compileOnly(libs.spring.boot.cache)
    compileOnly(libs.micrometer.core)

    testImplementation(project(":legio-testing"))
    testImplementation(libs.spring.boot.cache)
    testImplementation(libs.micrometer.core)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

tasks.test {
    // The unconfigured node writes its identity under user.home.
    systemProperty("user.home", temporaryDir.absolutePath)
}
