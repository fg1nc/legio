import com.tngtech.archunit.ArchConfiguration
import com.tngtech.archunit.core.domain.JavaClasses
import com.tngtech.archunit.core.domain.JavaType
import com.tngtech.archunit.core.domain.JavaModifier.PUBLIC
import com.tngtech.archunit.core.importer.ClassFileImporter
import com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses
import java.nio.file.Path

buildscript {
    val versions = project.extensions.getByType<VersionCatalogsExtension>().named("libs")
    val archunit = versions.findVersion("archunit").get().requiredVersion
    repositories { mavenCentral() }
    dependencies { classpath("com.tngtech.archunit:archunit:$archunit") }
}

// Extension points belong in io.fginc.legio.spi. A new service on the member or a new type in one of
// the optional engines merits an explicit review, even if it obeys the current layer order.
val optionalPackages = setOf("io.fginc.legio.api.protocol", "io.fginc.legio.engine") +
    listOf("collections", "compute", "crypto", "dataset", "files", "nearcache", "persistence", "query", "raft", "stream").map { "io.fginc.legio.internal.$it" }
val extensionPackages = setOf("io.fginc.legio.spi", "io.fginc.legio.engine", "io.fginc.legio.api.protocol")
val publicPackages = setOf("io.fginc.legio", "io.fginc.legio.api") + extensionPackages
val adapterPackages = setOf(
    "java.net.http", "com.sun.net.httpserver", "java.sql", "javax.sql",
    "java.lang.management", "com.sun.management", "javax.management",
)
val httpConnections = setOf("java.net.HttpURLConnection", "javax.net.ssl.HttpsURLConnection")
val facades = setOf(
    "io.fginc.legio.LegioNode", "io.fginc.legio.api.Legio", "io.fginc.legio.api.Services",
    "io.fginc.legio.MemberContext", "io.fginc.legio.ServiceMaps", "io.fginc.legio.MemberStructures", "io.fginc.legio.MapQueries", "io.fginc.legio.MapQueries\$Client", "io.fginc.legio.MemberConsensus", "io.fginc.legio.CpSnapshot\$Monitor", "io.fginc.legio.TypeChecks",
    "io.fginc.legio.ClusterInfo\$Renderer", "io.fginc.legio.JvmInfo\$Sampler",
    "io.fginc.legio.LegioConfig\$Option", "io.fginc.legio.LegioConfig\$Options",
    "io.fginc.legio.LegioConfig\$ServiceEnvironment", "io.fginc.legio.LegioConfig\$StoragePolicy",
)
val baseline = file("gradle/core-surface.txt")

// Keep the erased type of a parameter such as T extends Engine as well as its generic name.
fun signatureType(type: JavaType): String {
    val raw = type.toErasure().name
    return if (type.name.startsWith(raw)) type.name else "${type.name} [$raw]"
}

fun coreSurface(classes: JavaClasses): Set<String> {
    val surface = sortedSetOf<String>()
    for (type in classes) {
        // HTTP, management and JDBC adapters can depend on the JDK alone, even deep in a private helper.
        for (dependency in type.directDependenciesFromSelf) {
            val target = dependency.targetClass
            if (target.packageName in adapterPackages || target.name in httpConnections) {
                surface.add("${type.name} -> ${target.name}")
            }
        }
        val exposed = type.packageName in publicPackages && PUBLIC in type.modifiers
        val optional = type.isTopLevelClass &&
            optionalPackages.any { type.packageName == it || type.packageName.startsWith("$it.") }
        if (exposed || optional) surface.add(type.name)
        val contract = type.packageName in extensionPackages || type.name in facades ||
            type.name.substringBefore('$') == "io.fginc.legio.MemberContext"
        if (exposed && contract) {
            type.methods.filter { PUBLIC in it.modifiers }.forEach { method ->
                val parameters = method.parameterTypes.joinToString(", ") { signatureType(it) }
                surface.add("${type.name}.${method.name}($parameters): ${signatureType(method.returnType)}")
            }
        }
    }
    return surface
}

// Inspect compiled classes only. No application dependencies should be loaded into Gradle.
fun productionClasses(paths: List<Path>): JavaClasses =
    ArchConfiguration.withThreadLocalScope<JavaClasses> { config ->
        config.setResolveMissingDependenciesFromClassPath(false)
        ClassFileImporter().importPaths(paths)
    }

subprojects {
    plugins.withType<JavaPlugin> {
        val main = extensions.getByType<SourceSetContainer>().getByName("main")
        val dirs = main.output.classesDirs
        val core = path == ":legio-core"
        val api = path == ":legio-api"
        val classpaths = if (core || api) {
            listOf(main.compileClasspathConfigurationName, main.runtimeClasspathConfigurationName)
                .associateWith { configurations.getByName(it).incoming.artifacts.resolvedArtifacts }
        } else emptyMap()
        val verify = tasks.register("checkModularity") {
            group = "verification"
            description = "Checks production dependencies and the boundaries of the Legio core"
            inputs.files(dirs)
            val report = layout.buildDirectory.file("reports/modularity/surface.txt")
            if (core || api) inputs.file(baseline)
            doLast {
                val violations = mutableListOf<String>()
                // Inspect resolved artifacts, including transitives and local file dependencies.
                for ((scope, artifacts) in classpaths) {
                    for (artifact in artifacts.get()) {
                        val id = artifact.id.componentIdentifier
                        if (core && id is ProjectComponentIdentifier && id.buildTreePath == ":legio-api") continue
                        violations.add("Forbidden production dependency on $scope: ${id.displayName}")
                    }
                }
                val paths = dirs.files.filter { it.isDirectory }.map { it.toPath() }
                val classes = productionClasses(paths)
                if (!core && classes.isNotEmpty()) {
                    val rule = noClasses().should().resideInAPackage("io.fginc.legio.internal..")
                        .orShould().dependOnClassesThat().resideInAPackage("io.fginc.legio.internal..")
                    violations.addAll(rule.evaluate(classes).failureReport.details)
                }
                if (core || api) {
                    // Both modules share one file. Compare each module only with the entries it owns,
                    // even when its last class was removed. Never rewrite the reviewed baseline here.
                    val expected = baseline.readLines().filter { it.startsWith("io.fginc.legio.api.") == api }.toSet()
                    val actual = coreSurface(classes)
                    report.get().asFile.apply {
                        parentFile.mkdirs()
                        writeText(actual.joinToString("") { "$it\n" })
                    }
                    val additions = actual - expected
                    val stale = expected - actual
                    if (additions.isNotEmpty()) {
                        violations.add("New core surface. Prefer an extension module. " +
                            "See docs/guidelines/modularite.md before changing gradle/core-surface.txt:")
                        violations.addAll(additions)
                    }
                    if (stale.isNotEmpty()) {
                        violations.add("Obsolete core surface. Remove from gradle/core-surface.txt:")
                        violations.addAll(stale)
                    }
                }
                check(violations.isEmpty()) { violations.joinToString("\n") }
            }
        }
        tasks.named("check") { dependsOn(verify) }
    }
}
