@echo off
rem Starts one Legio server (a data member with its HTTP API and web console) in this window.
rem Ctrl-C stops it: it hands its data over to the other members first.
rem
rem   legio-server.bat                 node on the first free port from 5701, HTTP from 8080
rem   set LEGIO_LITE_MEMBER=true       a member that stores no data
rem   set LEGIO_SEEDS=host1,host2      join nodes by address instead of multicast
rem   set LEGIO_BUILD=1                rebuild before starting
rem All LEGIO_* variables are listed in legio-core/src/main/java/io/fginc/legio/LegioConfig.java.
setlocal
call "%~dp0_legio-env.bat" legio-server || exit /b 1
title Legio server
call "%LEGIO_BIN%" %*
exit /b %errorlevel%
