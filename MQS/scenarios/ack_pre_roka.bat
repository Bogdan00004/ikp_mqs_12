@echo off
rem ACK pre roka (T = 500 ms): TS servisa 1 posle svakog slanja ceka 1500 ms pre nego sto postavi
rem rok, pa potvrda stigne dok poruka jos nema rok. Poruka ne sme da ostane u Pending-u.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === ACK pre roka ===
set "MQS_T_MS=500"
set "MQS_LINK_PORT=7410"

set "MQS_TEST_TS_DELAY_MS=1500"
set "MQS_ID=1"
set "MQS_PEER=-"
call "%L%" :start_service 6410 1
if errorlevel 1 goto finish
set "MQS_TEST_TS_DELAY_MS="
set "MQS_ID=2"
set "MQS_PEER=127.0.0.1"
call "%L%" :start_service 6411 10
if errorlevel 1 goto finish
call "%L%" :wait_log "veza je uspostavljena" "%WORK%\mqs_6410.log" "Veza sa servisom 2 je uspostavljena" 1 10

rem Pauza od 5 s je duza od kasnjenja i 4*T: poruka zaostala u Pending-u bi za to vreme dala FAILED.
call "%L%" :bg ra receiver 6411 10 "ocekivano=4" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :run sa sender 6410 10 4 64 1 "cekanje=20000" "dlq=0" "pauza=5000"
call "%L%" :wait_bg ra 60
call "%L%" :check "svih 4 isporuceno, bez naknadnog FAILED" "%WORK%\sa.out" "delivered=4 failed=0 neocekivano=0"
call "%L%" :check "DLQ je prazan" "%WORK%\sa.out" "DLQ kod=ok broj=0 "
call "%L%" :check "primalac dobio svaku poruku tacno jednom" "%WORK%\ra.out" "primljeno=4 razlicitih=4 duplikata=0 "
call "%L%" :value MIN "%WORK%\sa.out" notify_min_ms
set "EARLY=ne"
if %MIN% GEQ 0 if %MIN% LSS 1500 set "EARLY=da"
call "%L%" :check_value "potvrda je stigla pre postavljanja roka (%MIN% ms)" "%EARLY%" "da"

call "%L%" :stop_service 6411
call "%L%" :check_value "servis 2 se ugasio uredno" "%SVC_EXIT%" "0"
call "%L%" :stop_service 6410
call "%L%" :check_value "servis 1 se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%
