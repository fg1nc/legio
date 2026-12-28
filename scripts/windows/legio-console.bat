@echo off
rem Starts the interactive Legio console. It is itself a cluster node: it joins the servers already
rem running (same LEGIO_* settings), or starts a cluster alone. Type help for the commands, quit to leave.
rem legio-console.log is written to the current directory (or LEGIO_CONSOLE_LOG).
setlocal
call "%~dp0_legio-env.bat" legio-console || exit /b 1
title Legio console
call "%LEGIO_BIN%" %*
exit /b %errorlevel%
