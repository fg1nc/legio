// A program with its own Java, for the machine it is built on: `./gradlew :legio-server:packageArchive`.
// jpackage cannot build for another system. The archive holds one directory to extract anywhere, with
// LICENSE and NOTICE in it; on macOS, a `.app` with LICENSE and NOTICE beside it, since a file at the root
// of a bundle breaks its signature. No installer. Not GraalVM: a member loads deployed classes while it runs.
import java.lang.module.ModuleFinder
import org.gradle.kotlin.dsl.support.serviceOf

val app = the<JavaApplication>()
val program = project.name
val javaHome = File(System.getProperty("java.home"))
val osName = System.getProperty("os.name").lowercase()
val os = when {
    osName.startsWith("windows") -> "windows"
    osName.startsWith("mac") -> "macos"
    else -> "linux"
}
val arch = when (val name = System.getProperty("os.arch")) {
    "amd64", "x86_64" -> "x64"
    "aarch64" -> "arm64"
    else -> name
}
val image = layout.buildDirectory.dir("package/image")
val packageFiles = buildList {
    add(rootProject.file("LICENSE"))
    add(rootProject.file("NOTICE"))
    if (os == "windows" && program == "legio-server") {
        add(rootProject.file("scripts/windows/legio-cluster.bat"))
        add(rootProject.file("scripts/windows/_legio-port.bat"))
    }
}
val numericVersion = project.version.toString().substringBefore('-')
// macOS requires a positive first component in CFBundleVersion. Count builds from major 1
// so that 0.9.0 -> 1.9.0 and 1.0.0 -> 2.0.0 stay ordered. Finder shows the release version.
val buildVersion = if (os == "macos") {
    (numericVersion.substringBefore('.').toInt() + 1).toString() + "." + numericVersion.substringAfter('.')
} else numericVersion

// Every module of the JDK: a deployed application may use any of them, and would otherwise fail on this
// member only. Not the two that build runtimes: jlink refuses them when the JDK comes without jmods.
val modules = ModuleFinder.ofSystem().findAll().map { it.descriptor().name() }
    .filter { it != "jdk.jlink" && it != "jdk.jpackage" }.sorted()

// Where to copy JDBC drivers, beside lib/: Java expands the wildcard at each start.
tasks.named<CreateStartScripts>("startScripts") {
    doLast {
        for ((script, line, drivers) in listOf(
            Triple(unixScript, "CLASSPATH=", ":\$APP_HOME/drivers/*"),
            Triple(windowsScript, "set CLASSPATH=", ";%APP_HOME%\\drivers\\*"))) {
            val text = script.readText()
            val start = text.indexOf("\n$line") + 1
            check(start > 0) { "No class path in $script" }
            val end = text.indexOfAny(charArrayOf('\r', '\n'), start)
            script.writeText(text.substring(0, end) + drivers + text.substring(end))
        }
    }
}

val cleanPackageImage = tasks.register<Delete>("cleanPackageImage") { delete(image) }

val packageImage = tasks.register<Exec>("packageImage") {
    group = "distribution"
    description = "Builds $program with its own Java for this system (jpackage)"
    val install = tasks.named<Sync>("installDist")
    val jar = tasks.named<Jar>("jar").flatMap { it.archiveFileName }
    dependsOn(install, cleanPackageImage)
    inputs.dir(install.map { it.destinationDir.resolve("lib") })
    inputs.property("modules", modules)
    inputs.property("java", System.getProperty("java.runtime.version"))
    inputs.files(packageFiles)
    outputs.dir(image)
    executable = javaHome.resolve("bin/jpackage").path
    argumentProviders.add(CommandLineArgumentProvider {
        buildList {
            addAll(listOf("--type", "app-image", "--name", program, "--dest", image.get().asFile.path))
            addAll(listOf("--input", install.get().destinationDir.resolve("lib").path))
            addAll(listOf("--main-jar", jar.get(), "--main-class", app.mainClass.get()))
            addAll(listOf("--app-version", buildVersion, "--vendor", "Legio"))
            addAll(listOf("--add-modules", modules.joinToString(",")))
            // jpackage would also strip the JDK's line numbers, which stack traces need.
            addAll(listOf("--jlink-options", "--strip-native-commands --no-man-pages --no-header-files --compress=zip-6"))
            app.applicationDefaultJvmArgs.forEach { addAll(listOf("--java-options", it)) }
            if (os == "windows") add("--win-console")
            if (os == "macos") addAll(listOf("--mac-package-identifier", "io.fginc.legio.$program"))
        }
    })
    // Where to copy JDBC drivers: the launcher expands the wildcard at each start.
    val application = image.map { it.dir(when (os) {
        "macos" -> "$program.app/Contents/app"
        "windows" -> "$program/app"
        else -> "$program/lib/app"
    }) }
    val bundle = image.map { it.dir("$program.app") }
    val packageRoot = image.map { if (os == "macos") it else it.dir(program) }
    val exec = serviceOf<ExecOperations>()
    val files = serviceOf<FileSystemOperations>()
    doLast {
        files.copy { from(packageFiles); into(packageRoot) }
        val settings = application.get().file("$program.cfg").asFile
        val lines = settings.readLines()
        val last = lines.indexOfLast { it.startsWith("app.classpath=") }
        check(last >= 0) { "No class path in $settings" }
        settings.writeText((lines.take(last + 1) + "app.classpath=\$APPDIR/drivers/*" + lines.drop(last + 1))
            .joinToString("\n", postfix = "\n"))
        if (os == "macos") {
            // jpackage uses --app-version for both the build number and the displayed version.
            val plist = bundle.get().file("Contents/Info.plist").asFile
            exec.exec { commandLine("plutil", "-replace", "CFBundleShortVersionString", "-string", numericVersion, plist) }
            // The edits break the signature jpackage gave.
            exec.exec { commandLine("codesign", "--force", "--sign", "-", bundle.get().asFile.path) }
        }
    }
}

tasks.register<Exec>("packageArchive") {
    group = "distribution"
    description = "Archives $program with its own Java for this system"
    val file = layout.buildDirectory.file(
        "package/$program-${project.version}-$os-$arch" + if (os == "windows") ".zip" else ".tar.gz")
    dependsOn(packageImage)
    inputs.dir(image)
    outputs.file(file)
    // tar keeps the permissions and symbolic links of the runtime. Windows' own one also writes zip files;
    // the one of Git, often first on the path, does not.
    executable = if (os == "windows") System.getenv("SystemRoot") + "\\System32\\tar.exe" else "tar"
    argumentProviders.add(CommandLineArgumentProvider {
        val entries = if (os == "macos") listOf("$program.app", "LICENSE", "NOTICE") else listOf(program)
        val format = if (os == "windows") listOf("-a", "-c", "-f") else listOf("-czf")
        format + listOf(file.get().asFile.path, "-C", image.get().asFile.path) + entries
    })
}
