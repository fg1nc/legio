@echo off
rem Starts a local cluster: N Legio servers, each in its own window (default 3), then optionally the console.
rem Ports are taken in turn: nodes 5701, 5702..., HTTP API 8080, 8081...
rem
rem   legio-cluster.bat              3 servers
rem   legio-cluster.bat 5            5 servers
rem   legio-cluster.bat 3 console    3 servers, then the console in this window
rem Press Ctrl-C in a server's window to stop that node. Closing the window leaves it little time to hand over its data.
setlocal DisableDelayedExpansion
set "COUNT=%~1"
if not defined COUNT set "COUNT=3"
for /f "eol=0 delims=0123456789" %%i in ("%COUNT%") do goto :usage
if "%COUNT:~0,1%"=="0" goto :usage
if not "%~2"=="" if /i not "%~2"=="console" goto :usage
if not "%~3"=="" goto :usage

rem The server zip includes Java. Only the checkout has the build helper.
if exist "%~dp0_legio-env.bat" goto :checkout
set "SERVER=%~dp0legio-server.exe"
set "CONSOLE=%~dp0..\legio-console\legio-console.exe"
if not exist "%SERVER%" (
    echo [legio] Missing legio-server.exe beside %~nx0. 1>&2
    exit /b 1
)
if /i "%~2"=="console" if not exist "%CONSOLE%" (
    echo [legio] Extract the legio-console zip alongside legio-server first. 1>&2
    exit /b 1
)
call "%~dp0_legio-port.bat" || exit /b 1
goto :launch

:checkout
call "%~dp0_legio-env.bat" legio-server || exit /b 1
set "SERVER=%LEGIO_BIN%"
if /i "%~2"=="console" (
    call "%~dp0_legio-env.bat" legio-console || exit /b 1
)
set "CONSOLE=%LEGIO_BIN%"

:launch
for /l %%i in (1,1,%COUNT%) do (
    echo [legio] Starting server %%i of %COUNT%
    start "Legio server %%i" "%SERVER%" || exit /b 1
    rem One at a time, so that each takes the next port and finds the ones already up.
    ping -n 4 127.0.0.1 >nul
)
echo [legio] %COUNT% servers started. Web console: http://localhost:8080/

if /i "%~2"=="console" "%CONSOLE%"
exit /b 0

:usage
echo Usage: %~nx0 [number of servers] [console] 1>&2
exit /b 1
