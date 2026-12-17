@echo off
rem Ceka da se pojavi fajl iz prvog argumenta, pa upise prazan red; servis to cita kao Enter.
:wait
if exist "%~1" goto done
ping -n 2 127.0.0.1 >nul
goto wait
:done
echo.