@echo off
rem Potvrde za lokalni red (T = 300 ms): bez primaoca FAILED posle 4 roka, sa primaocem
rem DELIVERED, a primalac koji kasni duze od 4*T dobija poruke, ali posiljalac dobija FAILED.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Potvrde za lokalni red ===

set "MQS_T_MS=300"
call "%L%" :start_service 6200 1 2 3
if errorlevel 1 goto finish

call "%L%" :run p1 sender 6200 1 20 32 1 "cekanje=10000"
call "%L%" :check "bez primaoca: svih 20 prihvaceno" "%WORK%\p1.out" "poslato=20 ok=20 "
call "%L%" :check "bez primaoca: svih 20 neisporuceno" "%WORK%\p1.out" "delivered=0 failed=20 neocekivano=0"
call "%L%" :check_re "bez primaoca: FAILED tek posle 4*T" "%WORK%\p1.out" "notify_min_ms=1[2-9][0-9][0-9] "

call "%L%" :bg r2 receiver 6200 2 "ocekivano=50" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :run p2 sender 6200 2 50 64 1 "cekanje=10000"
call "%L%" :wait_bg r2 60
call "%L%" :check "sa primaocem: svih 50 isporuceno" "%WORK%\p2.out" "delivered=50 failed=0 neocekivano=0"
call "%L%" :check "sa primaocem: primalac dobio svih 50 tacno jednom" "%WORK%\r2.out" "primljeno=50 razlicitih=50 duplikata=0 "

call "%L%" :bg r3 receiver 6200 3 "ocekivano=3" "kasni=2000" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :run p3 sender 6200 3 3 32 1 "cekanje=20000"
call "%L%" :wait_bg r3 60
call "%L%" :check "primalac kasni: posiljalac dobio FAILED za sve 3" "%WORK%\p3.out" "delivered=0 failed=3 neocekivano=0"
call "%L%" :check "primalac kasni: poruke ipak stigle tacno jednom" "%WORK%\r3.out" "primljeno=3 razlicitih=3 duplikata=0 "

call "%L%" :stop_service 6200
call "%L%" :check_value "servis se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%
