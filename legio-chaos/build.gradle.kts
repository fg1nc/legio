plugins { application }

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

application { mainClass.set("io.fginc.legio.chaos.Chaos") }

tasks.named<JavaExec>("run") {
    dependsOn(":legio-server:jibDockerBuild")
    for ((key, fallback) in mapOf("scenario" to "crash", "duration" to "30", "seed" to "1")) {
        args(providers.gradleProperty(key).getOrElse(fallback))
    }
}
