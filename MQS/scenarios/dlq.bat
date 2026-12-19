@echo off
rem DLQ za lokalni red (T = 300 ms): GetDeadLetters, Resend, kasna potvrda i DLQ koji pripada
rem samo procesu koji je poslao poruke.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === DLQ ===

set "MQS_T_MS=300"
call "%L%" :start_service 6300 1 2
if errorlevel 1 goto finish

rem 20 poruka bez primaoca, pa Resend prvih 5: ponovo zavrse u DLQ.
call "%L%" :run d1 sender 6300 1 20 32 1 "cekanje=10000" "dlq=5"
call "%L%" :check "bez primaoca: svih 20 prihvaceno" "%WORK%\d1.out" "poslato=20 ok=20 "
call "%L%" :check "FAILED za 20 poruka i za 5 ponovo poslatih" "%WORK%\d1.out" "delivered=0 failed=25 neocekivano=0"
call "%L%" :check "DLQ ima 20 neostecenih, Resend 5, posle opet 20" "%WORK%\d1.out" "DLQ kod=ok broj=20 ostecenih=0 ponovo_ok=5 posle=20"

rem Primalac se javi tek posle FAILED: poruke su i dalje u redu, a kasne potvrde prazne DLQ.
call "%L%" :bg d2 sender 6300 2 10 32 1 "cekanje=10000" "dlq=0" "pauza=5000"
call "%L%" :sleep 3
call "%L%" :bg r2 receiver 6300 2 "ocekivano=10" "ukupno=60"
call "%L%" :wait_bg d2 60
call "%L%" :wait_bg r2 60
call "%L%" :check "kasni primalac: posiljalac dobio FAILED za svih 10" "%WORK%\d2.out" "delivered=0 failed=10 neocekivano=0"
call "%L%" :check "kasni primalac: dobio svih 10 tacno jednom" "%WORK%\r2.out" "primljeno=10 razlicitih=10 duplikata=0 "
call "%L%" :check "kasne potvrde ispraznile DLQ" "%WORK%\d2.out" "DLQ kod=ok broj=0 "

rem Drugi proces ne vidi tudje poruke i ne moze da ih posalje ponovo.
call "%L%" :run d3 dead 6300 1
call "%L%" :check "drugi proces: prazan DLQ" "%WORK%\d3.out" "DEAD red=1 kod=ok broj=0 "
call "%L%" :run d4 resend 6300 1 1
call "%L%" :check "drugi proces: Resend tudje poruke R_NOT_FOUND" "%WORK%\d4.out" "RESEND red=1 poruka=1 kod=not_found"

call "%L%" :stop_service 6300
call "%L%" :check_value "servis se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%
