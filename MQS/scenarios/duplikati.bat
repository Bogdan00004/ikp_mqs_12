@echo off
rem Duplikati (T = 2 s): isti MSG stize vise puta, a primalac dobija poruku tacno jednom.
rem ACK se zadrzava tako sto TS servisa 2 posle svake svoje poruke ceka 2 s, pa ACK koji je u PO
rem iza tih poruka stigne tek posle ponovljenih slanja, ili cak posle 4*T.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Duplikati ===
set "MQS_T_MS=2000"
set "MQS_LINK_PORT=7430"

set "MQS_ID=1"
set "MQS_PEER=-"
call "%L%" :start_service 6430 1
if errorlevel 1 goto finish
set "MQS_TEST_TS_DELAY_MS=2000"
set "MQS_ID=2"
set "MQS_PEER=127.0.0.1"
call "%L%" :start_service 6431 10 11 12
if errorlevel 1 goto finish
call "%L%" :wait_log "veza je uspostavljena" "%WORK%\mqs_6430.log" "Veza sa servisom 2 je uspostavljena" 1 10

rem Red 10 nema primaoca dok traju sva 4 slanja: u redu je ipak po jedna poruka.
call "%L%" :run sc sender 6430 10 5 32 1 "cekanje=20000"
call "%L%" :check "bez primaoca: FAILED za svih 5 posle 4 slanja" "%WORK%\sc.out" "delivered=0 failed=5 neocekivano=0"
call "%L%" :run rc receiver 6431 10 "mirovanje=3" "ukupno=30"
call "%L%" :check "bez primaoca: kasni primalac dobio svaku jednom" "%WORK%\rc.out" "primljeno=5 razlicitih=5 duplikata=0 "

call "%L%" :bg r1 receiver 6430 1 "ocekivano=9" "mirovanje=60" "ukupno=90"
call "%L%" :bg r11 receiver 6431 11 "mirovanje=20" "ukupno=90"
call "%L%" :bg r12 receiver 6431 12 "mirovanje=20" "ukupno=90"
call "%L%" :sleep 2

rem 3 poruke servisa 2 zadrze ACK oko 5 s: posle ponovljenih slanja, a pre 4*T.
call "%L%" :bg b1 sender 6431 1 3 32 1 1 "cekanje=30000"
call "%L%" :sleep 1
call "%L%" :run s1 sender 6430 11 5 32 1 "cekanje=20000"
call "%L%" :wait_bg b1 60
call "%L%" :check "ACK posle ponovnih slanja: svih 5 isporuceno" "%WORK%\s1.out" "delivered=5 failed=0 neocekivano=0"
call "%L%" :value MIN "%WORK%\s1.out" notify_min_ms
set "LATE=ne"
if %MIN% GEQ 2000 set "LATE=da"
call "%L%" :check_value "ACK je stigao posle ponovnog slanja (%MIN% ms)" "%LATE%" "da"

rem 6 poruka zadrze ACK oko 11 s: FAILED je vec javljen, a kasni ACK prazni DLQ.
call "%L%" :bg b2 sender 6431 1 6 32 1 4 "cekanje=30000"
call "%L%" :sleep 1
call "%L%" :run s2 sender 6430 12 5 32 1 "cekanje=20000" "dlq=0" "pauza=6000"
call "%L%" :wait_bg b2 60
call "%L%" :check "ACK posle 4*T: FAILED za svih 5" "%WORK%\s2.out" "delivered=0 failed=5 neocekivano=0"
call "%L%" :check "ACK posle 4*T: poruke su obrisane iz DLQ" "%WORK%\s2.out" "DLQ kod=ok broj=0 "

call "%L%" :wait_bg r1 90
call "%L%" :wait_bg r11 90
call "%L%" :wait_bg r12 90
call "%L%" :check "ACK posle ponovnih slanja: primalac dobio svaku jednom" "%WORK%\r11.out" "primljeno=5 razlicitih=5 duplikata=0 "
call "%L%" :check "ACK posle 4*T: primalac dobio svaku jednom" "%WORK%\r12.out" "primljeno=5 razlicitih=5 duplikata=0 "
call "%L%" :check "poruke servisa 2 stigle tacno jednom" "%WORK%\r1.out" "primljeno=9 razlicitih=9 duplikata=0 "

call "%L%" :stop_service 6431
call "%L%" :check_value "servis 2 se ugasio uredno" "%SVC_EXIT%" "0"
call "%L%" :stop_service 6430
call "%L%" :check_value "servis 1 se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%
