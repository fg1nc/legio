plugins { application }

// Release load bench: drives a real cluster of virtual machines (vagrant/), never published.
dependencies {
    // The history checker of the fault bench.
    implementation(project(":legio-chaos"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

application {
    mainClass.set("io.fginc.legio.stress.Stress")
    applicationDefaultJvmArgs = listOf("-Xmx2g")
}
