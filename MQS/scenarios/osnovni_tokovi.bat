@echo off
rem Osnovni tokovi: jedan posiljalac, jedan primalac, 100 poruka bez potvrde i sa potvrdom.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Osnovni tokovi ===

call "%L%" :start_service 6000 1 2 3
if errorlevel 1 goto finish

for %%A in (0 1) do call :tok %%A

rem Potvrda stize tek kad se povratni poziv primaoca vrati.
call "%L%" :bg rcvd receiver 6000 2 "ocekivano=5" "kasni=200" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :run sndd sender 6000 2 5 64 1 1 "cekanje=60000"
call "%L%" :wait_bg rcvd 60
call "%L%" :check "potvrda: svih 5 isporuceno" "%WORK%\sndd.out" "delivered=5 failed=0 neocekivano=0"
call "%L%" :check_re "potvrda stize tek posle povratka iz poziva" "%WORK%\sndd.out" "notify_min_ms=[1-9][0-9][0-9]"
call "%L%" :check "primalac sa zakasnelim pozivom primio 5" "%WORK%\rcvd.out" "primljeno=5 razlicitih=5 duplikata=0"

call "%L%" :stop_service 6000
call "%L%" :check_value "servis se ugasio uredno" "%SVC_EXIT%" "0"
goto finish

:tok
set "A=%~1"
set /a "FIRST=1+1000*%A%"
call "%L%" :bg rcv%A% receiver 6000 1 "ocekivano=100" "ukupno=90"
call "%L%" :sleep 2
call "%L%" :run snd%A% sender 6000 1 100 128 %A% %FIRST% "cekanje=60000"
call "%L%" :wait_bg rcv%A% 90
call "%L%" :check_value "needAck=%A%: posiljalac zavrsio" "%RC%" "0"
call "%L%" :check "needAck=%A%: svih 100 poruka prihvaceno" "%WORK%\snd%A%.out" "poslato=100 ok=100 "
call "%L%" :check "needAck=%A%: primalac dobio svih 100 tacno jednom" "%WORK%\rcv%A%.out" "primljeno=100 razlicitih=100 duplikata=0 neuredno=0 ostecenih=0 van_opsega=0"
if "%A%"=="1" call "%L%" :check "needAck=1: svih 100 isporuceno" "%WORK%\snd1.out" "delivered=100 failed=0 neocekivano=0"
if "%A%"=="0" call "%L%" :check "needAck=0: nema obavestenja" "%WORK%\snd0.out" "delivered=0 failed=0 neocekivano=0"
exit /b 0

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%