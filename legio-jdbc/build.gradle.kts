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

val driver = tasks.register<Sync>("driver") {
    group = "distribution"
    description = "Collects the Legio JDBC driver and its runtime jars for SQL clients"
    into(layout.buildDirectory.dir("driver"))
    from(tasks.jar, configurations.runtimeClasspath)
    from(rootProject.file("LICENSE"), rootProject.file("NOTICE"))
}

tasks.register<Zip>("driverZip") {
    group = "distribution"
    description = "Packages the driver and its runtime jars for DBeaver, IntelliJ IDEA and DataGrip"
    archiveClassifier.set("driver")
    into("driver") { from(driver) }
}

// DriverVersion reads these values even when running from classes instead of the packaged jar.
tasks.processResources {
    val versionString = project.version.toString()
    inputs.property("driverVersion", versionString)
    filesMatching("legio-jdbc.properties") { expand("version" to versionString) }
}

val driverFatJar = tasks.register<Jar>("driverFatJar") {
    group = "distribution"
    description = "Builds a standalone JDBC driver for the class path of a SQL client"
    archiveClassifier.set("all")
    duplicatesStrategy = DuplicatesStrategy.FAIL
    manifest.attributes("Multi-Release" to "true")
    from(sourceSets.main.get().output)
    into("META-INF") { from(rootProject.file("LICENSE"), rootProject.file("NOTICE")) }
    configurations.runtimeClasspath.get().forEach { dependency ->
        from(zipTree(dependency)) {
            // Expose only Legio's JDBC provider. Avatica is instantiated by LegioDriver.
            exclude("META-INF/services/java.sql.Driver", "META-INF/MANIFEST.MF", "META-INF/INDEX.LIST")
            exclude("META-INF/*.SF", "META-INF/*.RSA", "META-INF/*.DSA", "**/module-info.class")
            eachFile {
                if (path.startsWith("META-INF/") && (name.contains("LICENSE") || name == "NOTICE" || name == "DEPENDENCIES")) {
                    path = "META-INF/licenses/${dependency.name}/$name"
                }
            }
        }
    }
}

// Exercise the packaged driver with no loose production classes or dependency jars.
val testDriverFatJar = tasks.register<Test>("testDriverFatJar") {
    group = "verification"
    description = "Runs the JDBC driver tests against the standalone jar"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().output + files(driverFatJar) +
        (configurations.testRuntimeClasspath.get() - configurations.runtimeClasspath.get())
}
tasks.check { dependsOn(testDriverFatJar) }
