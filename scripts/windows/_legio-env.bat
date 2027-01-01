@echo off
rem Common setup of the Legio Windows scripts; called by legio-server.bat, legio-cluster.bat and
rem legio-console.bat, not meant to be run alone. Usage: call _legio-env.bat <module>
rem   - sets LEGIO_ROOT (the repository) and LEGIO_BIN (the module's start script)
rem   - finds a Java to start Gradle when JAVA_HOME is not set; Gradle then takes or downloads the JDK 25
rem   - builds the module (gradlew installDist) when it is not built yet, or when LEGIO_BUILD=1
rem   - moves the multicast port off the UDP ports Windows reserves (Hyper-V, WSL, Docker)

for %%i in ("%~dp0..\..") do set "LEGIO_ROOT=%%~fi"
set "LEGIO_MODULE=%~1"
set "LEGIO_BIN=%LEGIO_ROOT%\%LEGIO_MODULE%\build\install\%LEGIO_MODULE%\bin\%LEGIO_MODULE%.bat"

rem --- Java for Gradle (8 or later). The start script uses the JDK that built the module ------
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" goto :java_ok
set "JAVA_HOME="
for /d %%j in ("%ProgramFiles%\Eclipse Adoptium\jdk-*" "%ProgramFiles%\Java\jdk-*" "%ProgramFiles%\Microsoft\jdk-*" "%ProgramFiles%\Zulu\zulu-*" "%ProgramFiles%\Amazon Corretto\jdk*" "%USERPROFILE%\.jdks\*") do (
    if exist "%%~j\bin\java.exe" set "JAVA_HOME=%%~j"
)
if defined JAVA_HOME goto :java_ok
where java >nul 2>nul
if not errorlevel 1 goto :java_ok
echo [legio] No Java found: install one, 8 or later, or set JAVA_HOME. Gradle then finds or downloads Java 25. 1>&2
exit /b 1
:java_ok

rem --- Build ---------------------------------------------------------------------------------
if "%LEGIO_BUILD%"=="1" goto :build
if exist "%LEGIO_BIN%" goto :built
:build
echo [legio] Building %LEGIO_MODULE% (gradlew :%LEGIO_MODULE%:installDist)...
call "%LEGIO_ROOT%\gradlew.bat" -p "%LEGIO_ROOT%" --console=plain -q :%LEGIO_MODULE%:installDist
if errorlevel 1 (
    echo [legio] Build of %LEGIO_MODULE% failed. 1>&2
    exit /b 1
)
:built

call "%~dp0_legio-port.bat"
exit /b %errorlevel%
