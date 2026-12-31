plugins { `java-library` }
tasks.jar { manifest.attributes("Automatic-Module-Name" to "io.fginc.legio.jdbc.server") }

dependencies {
    api(project(":legio-core"))
    api(project(":legio-sql"))
    runtimeOnly(project(":legio-dataset"))
    implementation(libs.avatica.core)
    implementation(platform(libs.jackson.bom))
    constraints {
        implementation(libs.guava)
        implementation(libs.httpclient5)
        implementation(libs.httpcore5)
        implementation(libs.httpcore5.h2)
    }
    testImplementation(project(":legio-jdbc"))
    testRuntimeOnly(project(":legio-backup"))
    testRuntimeOnly(project(":legio-persistence"))
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    testImplementation(project(":legio-stream-client"))
    testRuntimeOnly(project(":legio-collections"))
}

// An isolated, loopback-only sample that runs until Ctrl+C. The server library never starts a listener by itself.
// Not named "demo": `./gradlew demo` runs every task of that name.
tasks.register<JavaExec>("jdbcDemo") {
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("io.fginc.legio.jdbc.server.JdbcDemo")
}

// Keep sample code out of the published server jar.
tasks.register<Sync>("stageDemo") {
    dependsOn(tasks.testClasses)
    into(layout.buildDirectory.dir("demo"))
    into("classes") {
        from(sourceSets.test.get().output.classesDirs)
        include("**/JdbcDemo*.class")
    }
    into("lib") { from(tasks.jar, configurations.runtimeClasspath) }
    from(rootProject.file("LICENSE"), rootProject.file("NOTICE"))
}

// The TLS probe runs the client in a child JVM so its trust store is private to the test.
tasks.test {
    val runtime = sourceSets.test.get().runtimeClasspath
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        listOf("-Dlegio.jdbc.test.classpath=" + runtime.asPath)
    })
}
