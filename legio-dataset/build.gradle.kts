plugins { `java-library` }

val storage = configurations.create("storage")
val voters = configurations.create("voters")

dependencies {
    implementation(project(":legio-operations-api"))
    api(project(":legio-dataset-client"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
    api(project(":legio-compute"))
    implementation(project(":legio-coordination"))
    add("storage",project(":legio-core"))
    add("voters",project(":legio-raft"))
}

// A and B have only core and API unless voting, in which case they add Raft. C discovers both engines on the actual module path.
val moduleSmoke = tasks.register<JavaExec>("moduleSmoke") {
    val modules = files(tasks.jar, configurations.runtimeClasspath)
    val source = file("src/smoke/DatasetSmoke.java")
    val storageSource = file("src/smoke/StorageSmoke.java")
    inputs.files(modules, storage, voters, source, storageSource)
    mainClass.set(source.absolutePath)
    doFirst {
        jvmArgs("--module-path", modules.asPath, "--add-modules", "io.fginc.legio.dataset.client")
        args(storage.asPath, storageSource.absolutePath, voters.asPath)
    }
}
tasks.check { dependsOn(moduleSmoke) }
