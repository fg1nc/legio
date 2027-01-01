plugins { `java-library` }

// SQL on datasets: Calcite parses and plans on the member that submits, the dataset engine executes.
// DuckDB is only the reference the tests compare results with.
dependencies {
    testRuntimeOnly(project(":legio-dataset"))
    api(project(":legio-dataset-client"))
    implementation(project(":legio-dataset-jdbc"))
    api(project(":legio-dataset-parquet"))
    implementation(libs.calcite.core)
    // Raise what Calcite pulls in at older releases. These floors reach every module that ships legio-sql;
    // Calcite still decides which of these libraries are present.
    implementation(platform(libs.jackson.bom))
    constraints {
        implementation(libs.guava)
        implementation(libs.httpclient5)
        implementation(libs.httpcore5)
        implementation(libs.httpcore5.h2)
    }
    // Calcite asks for the 1.7 API; the providers of the other modules need the 2.0 one.
    runtimeOnly(libs.slf4j.api)

    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testImplementation(libs.duckdb)
    testImplementation(libs.h2)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(libs.logback.classic)
    testRuntimeOnly(libs.postgresql)
}

// Calcite has no module-info and no Automatic-Module-Name, so Gradle would leave it on the class path,
// where module io.fginc.legio.sql cannot read it. The main classes are compiled with the whole class path as
// module path instead: its jars are then the automatic modules named after them.
tasks.named<JavaCompile>("compileJava") {
    modularity.inferModulePath.set(false)
    val dependencies = classpath
    inputs.files(dependencies).withNormalizer(ClasspathNormalizer::class)
    options.compilerArgumentProviders.add(CommandLineArgumentProvider { listOf("--module-path", dependencies.asPath) })
    // Calcite's classes carry annotations of libraries it does not depend on.
    options.compilerArgs.add("-Xlint:-classfile")
    classpath = files()
}
tasks.named<Javadoc>("javadoc") {
    modularity.inferModulePath.set(false)
    val dependencies = classpath
    doFirst {
        options.modulePath = dependencies.files.toList()
        classpath = files()
    }
}

tasks.test {
    // An H2-only result cannot stand in for a live PostgreSQL run. Keep the JDBC URL out of cache keys.
    if (providers.environmentVariable("LEGIO_TEST_POSTGRESQL").isPresent) {
        doNotTrackState("Tests also depend on an external PostgreSQL server")
    }
    // DuckDB loads its native library.
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}
