@echo off
rem Pokretanje i uredno gasenje servisa bez saobracaja.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Pokretanje i gasenje servisa ===

call "%L%" :start_service 6000 1 2 3
if errorlevel 1 goto finish
call "%L%" :stop_service 6000
call "%L%" :check_value "izlazni kod servisa je 0" "%SVC_EXIT%" "0"
call "%L%" :check "servis je ispisao poruku o pokretanju" "%WORK%\mqs_6000.log" "Servis 1 slusa procese na portu 6000"
call "%L%" :check "servis je ispisao poruku o gasenju" "%WORK%\mqs_6000.log" "Gasenje servisa"
call "%L%" :check_stopped "proces servisa ne postoji"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%