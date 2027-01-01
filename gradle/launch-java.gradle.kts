// The Java that runs the start scripts of an application. installDist writes the home of the build's JDK in
// the file java-home, beside bin/ and lib/: those scripts use it, whatever JAVA_HOME and the PATH say.
// Elsewhere (distZip, distTar), or once that JDK is gone, they take JAVA_HOME, then the PATH, and refuse a
// Java older than the code. The packages with their own Java (gradle/app-package.gradle.kts) have no script.

val needed = the<JavaPluginExtension>().targetCompatibility.majorVersion

val unixBuildJava = """
# The JDK that built this installation.
BUILD_JAVA_HOME=
if [ -r "${'$'}APP_HOME/java-home" ] ; then
    IFS= read -r BUILD_JAVA_HOME < "${'$'}APP_HOME/java-home" || :
    if [ -x "${'$'}BUILD_JAVA_HOME/bin/java" ] ; then
        JAVA_HOME=${'$'}BUILD_JAVA_HOME
    else
        BUILD_JAVA_HOME=
    fi
fi

""".trimStart()

// A version that cannot be read is let through: java then says what is wrong.
val unixCheck = """
if [ -z "${'$'}BUILD_JAVA_HOME" ] ; then
    JAVA_MAJOR=${'$'}( "${'$'}JAVACMD" -version 2>&1 | sed -n 's/^[a-z]* version "\(1\.\)\{0,1\}\([0-9][0-9]*\).*/\2/p' )
    if [ "${'$'}{JAVA_MAJOR:-$needed}" -lt $needed ] ; then
        die "ERROR: ${'$'}APP_BASE_NAME needs Java $needed or later, and ${'$'}JAVACMD is Java ${'$'}JAVA_MAJOR.

Install a newer Java, or set the JAVA_HOME variable to one."
    fi
fi

""".trimStart()

val windowsBuildJava = """
@rem The JDK that built this installation.
set BUILD_JAVA_HOME=
if not exist "%APP_HOME%\java-home" goto findJava
set /p BUILD_JAVA_HOME=<"%APP_HOME%\java-home"
if exist "%BUILD_JAVA_HOME%\bin\java.exe" goto useBuildJava
set BUILD_JAVA_HOME=
goto findJava
:useBuildJava
set JAVA_HOME=%BUILD_JAVA_HOME%
:findJava

""".trimStart()

val windowsCheck = """
if defined BUILD_JAVA_HOME goto javaChecked
set JAVA_VERSION=
set JAVA_MAJOR=
for /f "tokens=2,3" %%a in ('call "%JAVA_EXE%" -version 2^>^&1') do if "%%a"=="version" set JAVA_VERSION=%%~b
for /f "tokens=1,2 delims=.-+_" %%a in ("%JAVA_VERSION%") do if "%%a"=="1" (set JAVA_MAJOR=%%b) else (set JAVA_MAJOR=%%a)
if not defined JAVA_MAJOR goto javaChecked
if %JAVA_MAJOR% geq $needed goto javaChecked

1>&2 echo.
1>&2 echo ERROR: %APP_BASE_NAME% needs Java $needed or later, and "%JAVA_EXE%" is Java %JAVA_MAJOR%.
1>&2 echo.
1>&2 echo Install a newer Java, or set the JAVA_HOME variable to one.

"%COMSPEC%" /c exit 1
goto exitWithErrorLevel

:javaChecked
""".trimStart()

fun insert(script: File, newline: String, vararg blocks: Pair<String, String>) {
    var text = script.readText()
    for ((line, block) in blocks) {
        val anchor = newline + line + newline
        check(text.split(anchor).size == 2) { "Expected one line '$line' in $script" }
        text = text.replace(anchor, newline + block.replace("\n", newline) + line + newline)
    }
    script.writeText(text)
}

tasks.named<CreateStartScripts>("startScripts") {
    inputs.property("launchJava", listOf(unixBuildJava, unixCheck, windowsBuildJava, windowsCheck))
    doLast {
        insert(unixScript, "\n",
            "# Determine the Java command to use to start the JVM." to unixBuildJava,
            "# Increase the maximum file descriptors if we can." to unixCheck)
        insert(windowsScript, "\r\n",
            "@rem Find java.exe" to windowsBuildJava,
            "@rem Setup the command line" to windowsCheck)
    }
}

tasks.named<Sync>("installDist") {
    val javaHome: String = System.getProperty("java.home")
    inputs.property("javaHome", javaHome)
    doLast { destinationDir.resolve("java-home").writeText(javaHome + "\n") }
}
