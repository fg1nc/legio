@echo off
rem Common setup of the Legio Windows scripts; called by legio-server.bat, legio-cluster.bat and
rem legio-console.bat, not meant to be run alone. Usage: call _legio-env.bat <module>
rem   - sets LEGIO_ROOT (the repository) and LEGIO_BIN (the module's start script)
rem   - finds a JDK when JAVA_HOME is not set
rem   - builds the module (gradlew installDist) when it is not built yet, or when LEGIO_BUILD=1
rem   - moves the multicast port off the UDP ports Windows reserves (Hyper-V, WSL, Docker)

for %%i in ("%~dp0..\..") do set "LEGIO_ROOT=%%~fi"
set "LEGIO_MODULE=%~1"
set "LEGIO_BIN=%LEGIO_ROOT%\%LEGIO_MODULE%\build\install\%LEGIO_MODULE%\bin\%LEGIO_MODULE%.bat"

rem --- JDK (Java 25 or later) ---------------------------------------------------------------
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" goto :java_ok
set "JAVA_HOME="
for /d %%j in ("%ProgramFiles%\Eclipse Adoptium\jdk-*" "%ProgramFiles%\Java\jdk-*" "%ProgramFiles%\Microsoft\jdk-*" "%ProgramFiles%\Zulu\zulu-*" "%ProgramFiles%\Amazon Corretto\jdk*" "%USERPROFILE%\.jdks\*") do (
    if exist "%%~j\bin\java.exe" set "JAVA_HOME=%%~j"
)
if defined JAVA_HOME goto :java_ok
where java >nul 2>nul
if not errorlevel 1 goto :java_ok
echo [legio] No JDK found: install Java 25 or later, or set JAVA_HOME. 1>&2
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

rem --- Multicast port --------------------------------------------------------------------------
rem Windows reserves ranges of UDP ports at boot (netsh int ipv4 show excludedportrange protocol=udp)
rem and the default 54327 often falls in one: the node then fails with "Address already in use: bind".
rem Every node of this machine runs the same check, so they all pick the same port. Nodes on other
rem machines must use it too: set LEGIO_MULTICAST_PORT on all of them, or use LEGIO_SEEDS.
if defined LEGIO_MULTICAST_PORT exit /b 0
if /i "%LEGIO_MULTICAST%"=="false" exit /b 0
set "LEGIO_MULTICAST_PORT=54327"
call :port_reserved %LEGIO_MULTICAST_PORT%
if not defined LEGIO_RESERVED exit /b 0
set "LEGIO_MULTICAST_PORT=45327"
:next_port
call :port_reserved %LEGIO_MULTICAST_PORT%
if not defined LEGIO_RESERVED goto :port_chosen
set /a LEGIO_MULTICAST_PORT+=1
goto :next_port
:port_chosen
echo [legio] UDP port 54327 is reserved by Windows: multicast discovery on port %LEGIO_MULTICAST_PORT% instead.
exit /b 0

:port_reserved
set "LEGIO_RESERVED="
for /f "tokens=1,2" %%a in ('netsh int ipv4 show excludedportrange protocol^=udp ^| findstr /r "^ *[0-9]"') do (
    if %1 GEQ %%a if %1 LEQ %%b set "LEGIO_RESERVED=1"
)
exit /b 0
