@echo off
rem Starts a local cluster: N Legio servers, each in its own window (default 3), then optionally the console.
rem Ports are taken in turn: nodes 5701, 5702..., HTTP API 8080, 8081...
rem
rem   legio-cluster.bat              3 servers
rem   legio-cluster.bat 5            5 servers
rem   legio-cluster.bat 3 console    3 servers, then the console in this window
rem Close a server's window (or Ctrl-C in it) to stop that node.
setlocal
set "COUNT=%~1"
if "%COUNT%"=="" set "COUNT=3"
set /a COUNT=%COUNT% 2>nul
if %COUNT% LSS 1 (
    echo Usage: %~nx0 [number of servers] [console] 1>&2
    exit /b 1
)

rem Build and choose the multicast port once, here: the windows inherit the result.
call "%~dp0_legio-env.bat" legio-server || exit /b 1
if /i "%~2"=="console" (
    call "%~dp0_legio-env.bat" legio-console || exit /b 1
)

for /l %%i in (1,1,%COUNT%) do (
    echo [legio] Starting server %%i of %COUNT%
    start "Legio server %%i" cmd /k call "%~dp0legio-server.bat"
    rem One at a time, so that each takes the next port and finds the ones already up.
    ping -n 4 127.0.0.1 >nul
)
echo [legio] %COUNT% servers started. Web console: http://localhost:8080/

if /i "%~2"=="console" call "%~dp0legio-console.bat"
exit /b 0
