@echo off
rem Opterecen izlazni bafer (T = 500 ms): TS servisa 1 zbog kasnjenja salje jednu poruku na 300 ms,
rem pa poslednje od 20 poruka cekaju u PO duze od 4*T. Rok tece tek od slanja, zato nijedna ne
rem sme da dobije FAILED dok ceka.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Opterecen izlazni bafer ===
set "MQS_T_MS=500"
set "MQS_LINK_PORT=7420"

set "MQS_TEST_TS_DELAY_MS=300"
set "MQS_ID=1"
set "MQS_PEER=-"
call "%L%" :start_service 6420 1
if errorlevel 1 goto finish
set "MQS_TEST_TS_DELAY_MS="
set "MQS_ID=2"
set "MQS_PEER=127.0.0.1"
call "%L%" :start_service 6421 10
if errorlevel 1 goto finish
call "%L%" :wait_log "veza je uspostavljena" "%WORK%\mqs_6420.log" "Veza sa servisom 2 je uspostavljena" 1 10

call "%L%" :bg rb receiver 6421 10 "ocekivano=20" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :run sb sender 6420 10 20 64 1 "cekanje=30000" "dlq=0"
call "%L%" :wait_bg rb 60
call "%L%" :check "svih 20 prihvaceno" "%WORK%\sb.out" "poslato=20 ok=20 "
call "%L%" :check "svih 20 isporuceno, nijedan FAILED" "%WORK%\sb.out" "delivered=20 failed=0 neocekivano=0"
call "%L%" :check "DLQ je prazan" "%WORK%\sb.out" "DLQ kod=ok broj=0 "
call "%L%" :check "primalac dobio svaku poruku tacno jednom i po redu" "%WORK%\rb.out" "primljeno=20 razlicitih=20 duplikata=0 neuredno=0 "
call "%L%" :value TOTAL_MS "%WORK%\sb.out" ms
set "LONG=ne"
if %TOTAL_MS% GEQ 4000 set "LONG=da"
call "%L%" :check_value "poslednje poruke su cekale duze od 4*T (ukupno %TOTAL_MS% ms)" "%LONG%" "da"

call "%L%" :stop_service 6421
call "%L%" :check_value "servis 2 se ugasio uredno" "%SVC_EXIT%" "0"
call "%L%" :stop_service 6420
call "%L%" :check_value "servis 1 se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%
