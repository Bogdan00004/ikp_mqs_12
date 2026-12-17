@echo off
rem Isti messageId od dva procesa: oba salju 1 do 1000 u isti red, nijedna poruka se ne odbacuje.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Isti messageId od dva procesa ===

call "%L%" :start_service 6000 1
if errorlevel 1 goto finish

call "%L%" :bg rcv receiver 6000 1 "ocekivano=2000" "ukupno=120"
call "%L%" :sleep 2
call "%L%" :bg sndA sender 6000 1 1000 64 1 1 "cekanje=100000"
call "%L%" :bg sndB sender 6000 1 1000 64 1 1 "cekanje=100000"
call "%L%" :wait_bg sndA 120
call "%L%" :wait_bg sndB 120
call "%L%" :wait_bg rcv 120
call "%L%" :check "prvi posiljalac: svih 1000 prihvaceno" "%WORK%\sndA.out" "poslato=1000 ok=1000 "
call "%L%" :check "drugi posiljalac: svih 1000 prihvaceno" "%WORK%\sndB.out" "poslato=1000 ok=1000 "
call "%L%" :check "prvi posiljalac: nema R_DUPLICATE" "%WORK%\sndA.out" "duplicate=0 "
call "%L%" :check "drugi posiljalac: nema R_DUPLICATE" "%WORK%\sndB.out" "duplicate=0 "
call "%L%" :check "prvi posiljalac: svih 1000 isporuceno" "%WORK%\sndA.out" "delivered=1000 failed=0 neocekivano=0"
call "%L%" :check "drugi posiljalac: svih 1000 isporuceno" "%WORK%\sndB.out" "delivered=1000 failed=0 neocekivano=0"
call "%L%" :check "primalac dobio 2000 poruka" "%WORK%\rcv.out" "primljeno=2000 razlicitih=1000 duplikata=1000 "

call "%L%" :stop_service 6000
call "%L%" :check_value "servis se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%