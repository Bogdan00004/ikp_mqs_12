@echo off
rem Greske: nepoznat red, prevelika poruka, duplikat, druga pretplata, pool od 4 bloka.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Greske ===

call "%L%" :start_service 6000 1 2 3
if errorlevel 1 goto finish

call "%L%" :run e1 sender 6000 99 3 16 0
call "%L%" :check "nepoznat red: R_UNKNOWN_QUEUE" "%WORK%\e1.out" "unknown_queue=3 "

call "%L%" :run e2 sender 6000 1 2 1025 0
call "%L%" :check "poruka od 1025 B: R_TOO_BIG" "%WORK%\e2.out" "too_big=2 "

call "%L%" :run e3 sender 6000 2 3 32 1 1 "cekanje=500" "ponovo=3"
call "%L%" :check "isti messageId dok prva ceka: prve tri prihvacene" "%WORK%\e3.out" "ok=3 "
call "%L%" :check "isti messageId dok prva ceka: R_DUPLICATE" "%WORK%\e3.out" "duplicate=3 "

call "%L%" :bg subA receiver 6000 3 "ukupno=8"
call "%L%" :sleep 2
call "%L%" :run subB receiver 6000 3 "ukupno=2"
call "%L%" :check_value "druga pretplata: izlazni kod 3" "%RC%" "3"
call "%L%" :check "druga pretplata: R_ALREADY_SUBSCRIBED" "%WORK%\subB.out" "pretplata=already_subscribed"
call "%L%" :wait_bg subA 30
call "%L%" :check "prva pretplata ostaje ispravna" "%WORK%\subA.out" "pretplata=ok"

call "%L%" :stop_service 6000
call "%L%" :check_value "servis se ugasio uredno" "%SVC_EXIT%" "0"

set "MQS_POOL_BLOCKS=4"
call "%L%" :start_service 6100 1 2 3
if errorlevel 1 goto finish
call "%L%" :run e5 sender 6100 1 10 32 0
call "%L%" :check_re "pool od 4 bloka: R_NO_BUFFER" "%WORK%\e5.out" "no_buffer=[1-9]"
call "%L%" :check_re "pool od 4 bloka: prihvaceno najvise 4" "%WORK%\e5.out" "ok=[0-4] "
call "%L%" :stop_service 6100
call "%L%" :check_value "servis sa malim pool-om se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%