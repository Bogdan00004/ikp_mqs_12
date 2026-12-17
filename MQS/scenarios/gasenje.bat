@echo off
rem Uredno gasenje: servis se gasi tokom saobracaja, pa se procesi gase tokom saobracaja.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Uredno gasenje ===

call "%L%" :start_service 6000 1 2
if errorlevel 1 goto finish

call "%L%" :bg grcv receiver 6000 1 "mirovanje=2" "ukupno=90"
call "%L%" :sleep 1
call "%L%" :bg gsnd sender 6000 1 500000 128 0 1
call "%L%" :sleep 2
call "%L%" :stop_service 6000
call "%L%" :check_value "servis se ugasio tokom saobracaja (izlazni kod 0)" "%SVC_EXIT%" "0"
call "%L%" :check "servis je ispisao poruku o gasenju" "%WORK%\mqs_6000.log" "Gasenje servisa"
call "%L%" :check_stopped "proces servisa ne postoji"
call "%L%" :wait_bg gsnd 90
call "%L%" :check_value "posiljalac se zavrsio bez zastoja" "%BG_RC%" "0"
call "%L%" :check_re "posiljalac je video prekid veze" "%WORK%\gsnd.out" "greska_veze=[1-9]"
call "%L%" :wait_bg grcv 90
call "%L%" :check_value "primalac se zavrsio bez zastoja" "%BG_RC%" "0"

call "%L%" :start_service 6000 1 2
if errorlevel 1 goto finish
call "%L%" :bg krcv receiver 6000 1 "ukupno=90"
call "%L%" :sleep 1
call "%L%" :bg ksnd sender 6000 1 500000 128 0 1
call "%L%" :sleep 2
call "%L%" :kill_testapp
call "%L%" :sleep 2
call "%L%" :run kok sender 6000 2 5 16 0
call "%L%" :check "servis prima nove procese posle naglog kraja starih" "%WORK%\kok.out" "ok=5 "
call "%L%" :stop_service 6000
call "%L%" :check_value "servis se ugasio uredno" "%SVC_EXIT%" "0"
call "%L%" :check_stopped "proces servisa ne postoji"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%