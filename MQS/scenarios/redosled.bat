@echo off
rem Redosled isporuke: 10.000 poruka, messageId raste bez preskakanja i ponavljanja.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Redosled isporuke ===

call "%L%" :start_service 6000 1
if errorlevel 1 goto finish

call "%L%" :bg rcv receiver 6000 1 "ocekivano=10000" "ukupno=120"
call "%L%" :sleep 2
call "%L%" :run snd sender 6000 1 10000 64 0 1
call "%L%" :wait_bg rcv 120
call "%L%" :check "svih 10000 poruka prihvaceno" "%WORK%\snd.out" "poslato=10000 ok=10000 "
call "%L%" :check "primalac dobio svih 10000 po redu, bez ponavljanja" "%WORK%\rcv.out" "primljeno=10000 razlicitih=10000 duplikata=0 neuredno=0 ostecenih=0 van_opsega=0"

call "%L%" :stop_service 6000
call "%L%" :check_value "servis se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%
