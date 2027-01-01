@echo off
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
