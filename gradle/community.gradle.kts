// This repository must build and run with public downloads alone: no account, key or private library.
// scripts/ci/community.py proves it from a blank checkout; this check names the line to fix, on every build.
val publicSources = setOf(
    "https://repo.maven.apache.org/maven2",
    "https://plugins.gradle.org/m2",
    "https://nodejs.org/dist", // the Node.js that builds SQL Studio
)
val inventory = file("docs/COMMUNITY.md")
val npmLocks = fileTree(rootDir) {
    include("**/package-lock.json")
    exclude("**/node_modules/**", "**/build/**")
}

val checkCommunity = tasks.register("checkCommunity") {
    group = "verification"
    description = "Fails on a private dependency source, or on a module missing from docs/COMMUNITY.md"
    doLast {
        val violations = sortedSetOf<String>()
        for (project in rootProject.allprojects) {
            for (repository in project.repositories + project.buildscript.repositories) {
                val url = (repository as? UrlArtifactRepository)?.url?.toString()?.trimEnd('/')
                if (url !in publicSources) {
                    violations.add("${project.path} downloads from ${repository.name} (${url ?: "a local directory"}), " +
                        "which is not a public source")
                }
            }
            // A jar on disk has no public origin. The files a task of this build makes are fine.
            for (configuration in project.configurations) {
                for (dependency in configuration.dependencies.withType<FileCollectionDependency>()) {
                    if (dependency.files.buildDependencies.getDependencies(null).isNotEmpty()) continue
                    violations.add("${project.path} takes local files in ${configuration.name}: " +
                        dependency.files.joinToString { it.name })
                }
            }
        }
        for (build in gradle.includedBuilds) violations.add("Included build ${build.name}")
        for (lock in npmLocks) {
            Regex("\"resolved\": \"([^\"]+)\"").findAll(lock.readText()).map { it.groupValues[1] }
                .filterNot { it.startsWith("https://registry.npmjs.org/") }
                .forEach { violations.add("${lock.relativeTo(rootDir)} downloads $it") }
        }

        // The first column of the module table.
        val listed = inventory.readLines().filter { it.startsWith("| [`legio-") }
            .map { it.substringAfter('`').substringBefore('`') }
        val modules = rootProject.subprojects.map { it.name }.toSet()
        (modules - listed.toSet()).forEach { violations.add("$it is missing from docs/COMMUNITY.md") }
        (listed.toSet() - modules).forEach { violations.add("docs/COMMUNITY.md lists $it, which is not a module") }
        check(violations.isEmpty()) { violations.joinToString("\n", "This build must stay public:\n") { "  $it" } }
    }
}

subprojects {
    plugins.withType<JavaPlugin> {
        tasks.named("check") { dependsOn(checkCommunity) }
    }
}
