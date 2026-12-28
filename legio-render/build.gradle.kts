plugins { `java-library` }

dependencies {
    implementation(project(":legio-operations-api"))

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

// Exercise service binding in named modules in addition to the ordinary class path.
val moduleSmoke = tasks.register<JavaExec>("moduleSmoke") {
    val modules = files(tasks.jar, configurations.runtimeClasspath)
    val source = file("src/smoke/RenderSmoke.java")
    inputs.files(modules, source)
    mainClass.set(source.absolutePath)
    doFirst {
        jvmArgs("--module-path", modules.asPath, "--add-modules", "io.fginc.legio.operations")
    }
}
tasks.check { dependsOn(moduleSmoke) }
