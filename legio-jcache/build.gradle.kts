plugins { `java-library` }

// JCache (JSR-107) provider on Legio maps. At run time: legio-core, slf4j and the JSR-107 API, nothing
// else. `check` runs the module's tests and the official TCK of the specification (task `tck`).
dependencies {
    api(project(":legio-core"))
    api(libs.jcache.api)
    implementation(libs.slf4j.api)

    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.archunit.junit5)
    testRuntimeOnly(libs.junit.launcher)
    testRuntimeOnly(libs.logback.classic)
}

// cache-api has no module-info and no Automatic-Module-Name, so Gradle would leave it on the class
// path, where module io.fginc.legio.jcache cannot read it. The main classes are compiled with the whole
// class path as module path instead: cache-api is then the automatic module cache.api, named after
// its jar, which this module requires on purpose.
tasks.named<JavaCompile>("compileJava") {
    modularity.inferModulePath.set(false)
    val dependencies = classpath
    inputs.files(dependencies).withNormalizer(ClasspathNormalizer::class)
    options.compilerArgumentProviders.add(CommandLineArgumentProvider { listOf("--module-path", dependencies.asPath) })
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
    // The nodes of a test share the JVM's ports and timing: one JVM at a time.
    maxParallelForks = 1
}

// The JSR-107 TCK (github.com/jsr107/jsr107tck), JUnit 4 tests shipped as the `tests` jar of
// javax.cache:cache-tests, run against this provider by the JUnit Platform's vintage engine. Every
// cache manager of the TCK starts its own Legio node, alone on 127.0.0.1 (no multicast, port 0).
// The annotation tests are left out: they test an interceptor of @CacheResult & co. (CDI, Spring,
// Guice), which a provider does not supply; the TCK's own build leaves them out the same way.
val tck = sourceSets.create("tck")
val tckSuite = configurations.create("tckSuite")
dependencies {
    tckSuite(variantOf(libs.jcache.tck) { classifier("tests") }) { isTransitive = false }
    add(tck.implementationConfigurationName, project(":legio-testing"))
    add(tck.implementationConfigurationName, platform(libs.junit.bom))
    add(tck.implementationConfigurationName, libs.junit.launcher)
    add(tck.runtimeOnlyConfigurationName, libs.jcache.tck)
    add(tck.runtimeOnlyConfigurationName, libs.junit4)
    add(tck.runtimeOnlyConfigurationName, libs.hamcrest.all)
    add(tck.runtimeOnlyConfigurationName, libs.junit.vintage)
    add(tck.runtimeOnlyConfigurationName, libs.logback.classic)
}
val tckClasses = tasks.register<Sync>("unpackTck") {
    description = "Unpacks the test classes of the JSR-107 TCK"
    from(tckSuite.elements.map { jars -> jars.map { zipTree(it) } })
    into(layout.buildDirectory.dir("tck-classes"))
}
val tckTask = tasks.register<Test>("tck") {
    group = "verification"
    description = "Runs the JSR-107 TCK against the Legio JCache provider"
    dependsOn(tckClasses)
    testClassesDirs = files(tckClasses.map { it.destinationDir })
    classpath = files(tckClasses.map { it.destinationDir }) + tck.runtimeClasspath + sourceSets.main.get().output +
        configurations.runtimeClasspath.get()
    useJUnitPlatform()
    filter {
        excludeTestsMatching("org.jsr107.tck.annotation.*")
    }
    // What the TCK unwraps its objects to (TestSupport.getUnwrapClass).
    systemProperty("javax.cache.CacheManager", "io.fginc.legio.jcache.LegioCacheManager")
    systemProperty("javax.cache.Cache", "io.fginc.legio.jcache.LegioCache")
    systemProperty("javax.cache.Cache.Entry", "io.fginc.legio.jcache.LegioCacheEntry")
    systemProperty("java.net.preferIPv4Stack", "true")
    // The TCK opens its own callback servers independently of the Legio nodes.
    systemProperty("org.jsr107.tck.support.server.address", "127.0.0.1")
    // The nodes the cache managers start: alone and quick, on ports TckPorts leases (LEGIO_PORT).
    environment("LEGIO_CLUSTER_NAME", "jcache-tck")
    environment("LEGIO_BIND_ADDRESS", "127.0.0.1")
    environment("LEGIO_PUBLIC_ADDRESS", "127.0.0.1")
    environment("LEGIO_MULTICAST", "false")
    environment("LEGIO_PERSIST_IDENTITY", "false")
    environment("LEGIO_BANNER", "false")
    environment("LEGIO_PARTITION_COUNT", "31")
    // The TCK's loaders, writers, listeners and entry processors travel to the primary of their key.
    environment("LEGIO_JAVA_SERIALIZATION_ALLOW", "org.jsr107.tck.**,domain.**,manager.**")
    maxParallelForks = 1
}
tasks.named("check") { dependsOn(tckTask) }
