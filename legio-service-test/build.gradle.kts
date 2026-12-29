plugins { `java-library` }

dependencies {
    implementation(project(":legio-core"))
    testImplementation(project(":legio-testing"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

// The test provider is discovered without adding its module as an explicit root.
val moduleSmoke = tasks.register<JavaExec>("moduleSmoke") {
    val client = configurations.runtimeClasspath.get()
    val modules = files(tasks.jar, client)
    val source = file("src/smoke/ServiceSmoke.java")
    inputs.files(modules, source)
    mainClass.set(source.absolutePath)
    doFirst {
        jvmArgs("--module-path", modules.asPath, "--add-modules", "io.fginc.legio")
        args(client.asPath, source.absolutePath)
    }
}
tasks.check { dependsOn(moduleSmoke) }

// Keep the test runtime and the echo provider off each engine's module path.
fun engineSmoke(name: String, program: String, vararg engines: String) {
    val runtime = configurations.create("${name}Modules") { isCanBeConsumed = false }
    for (engine in engines) dependencies.add(runtime.name, dependencies.project(":legio-$engine"))
    // Only the stream-to-topic scenario uses distributed collections.
    if (name == "stream") dependencies.add(runtime.name, dependencies.project(":legio-collections"))
    val smoke = tasks.register<JavaExec>("${name}Smoke") {
        val source = file("src/smoke/$program.java")
        inputs.files(runtime, source)
        mainClass.set(source.absolutePath)
        doFirst {
            val roots = engines.joinToString(",") { if (it == "stream") "io.fginc.legio.stream.client" else "io.fginc.legio.files" }
            jvmArgs("--module-path", runtime.asPath, "--add-modules", roots)
            args(*engines)
        }
    }
    tasks.check { dependsOn(smoke) }
}

engineSmoke("files", "FilesSmoke", "files")
engineSmoke("stream", "StreamSmoke", "stream")
engineSmoke("interop", "EngineInterop", "files", "stream")

// A caller that actually lacks every worker JAR. Keep the two module paths disjoint.
val clients = configurations.create("clients") { isCanBeConsumed = false }
val workers = configurations.create("workers") { isCanBeConsumed = false }
dependencies {
    for (name in listOf("dataset", "stream")) {
        add(clients.name, project(":legio-$name-client"))
        add(workers.name, project(":legio-$name"))
    }
    add(workers.name, project(":legio-files"))
    // Both the publisher and the primary hosting the topic need its provider.
    add(clients.name, project(":legio-collections"))
    add(workers.name, project(":legio-collections"))
}
val submissionSmoke = tasks.register<JavaExec>("submissionSmoke") {
    val source = file("src/smoke/SubmissionSmoke.java")
    inputs.files(clients, workers, source)
    mainClass.set(source.absolutePath)
    doFirst {
        jvmArgs("--module-path", clients.asPath, "--add-modules", "ALL-MODULE-PATH")
        args(workers.asPath, source.absolutePath)
    }
}
tasks.check { dependsOn(submissionSmoke) }
