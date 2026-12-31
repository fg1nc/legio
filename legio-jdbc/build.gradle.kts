plugins { `java-library` }

// A standalone JDBC client on the class path. No dependency on a node, a SQL planner or a server.
dependencies {
    implementation(libs.avatica.core)
    implementation(platform(libs.jackson.bom))
    constraints {
        implementation(libs.httpclient5)
        implementation(libs.httpcore5)
        implementation(libs.httpcore5.h2)
    }
    runtimeOnly(libs.slf4j.api)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

tasks.register<Sync>("driver") {
    group = "distribution"
    description = "Collects the Legio JDBC driver and its runtime jars for tools such as DBeaver"
    into(layout.buildDirectory.dir("driver"))
    from(tasks.jar, configurations.runtimeClasspath)
    from(rootProject.file("LICENSE"), rootProject.file("NOTICE"))
}
