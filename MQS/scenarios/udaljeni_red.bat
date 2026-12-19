@echo off
rem Udaljeni red (T = 2 s): posiljaoci su na servisu 1, a redovi i primaoci na servisu 2. Osnovni
rem tokovi, isti messageId, red bez primaoca, prekid veze pre i posle 4*T i restart servisa 1.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Udaljeni red ===
set "MQS_T_MS=2000"
set "LOG1=%WORK%\mqs_6400.log"

call :start1
if errorlevel 1 goto finish
call "%L%" :run u0 sender 6400 10 5 16 1 "cekanje=0"
call "%L%" :check "red drugog servisa nije poznat pre prve veze" "%WORK%\u0.out" "ok=0 unknown_queue=5 "
call :start2
if errorlevel 1 goto finish
call "%L%" :wait_log "veza je uspostavljena" "%LOG1%" "Veza sa servisom 2 je uspostavljena" 1 10

for %%A in (0 1) do call :tok %%A

rem DELIVERED stize tek kad se povratni poziv primaoca na drugom servisu vrati.
call "%L%" :bg r2 receiver 6401 10 "ocekivano=5" "kasni=200" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :run s2 sender 6400 10 5 64 1 1 "cekanje=20000"
call "%L%" :wait_bg r2 60
call "%L%" :check "potvrda: svih 5 isporuceno" "%WORK%\s2.out" "delivered=5 failed=0 neocekivano=0"
call "%L%" :check_re "potvrda stize tek posle povratka iz poziva" "%WORK%\s2.out" "notify_min_ms=[1-9][0-9][0-9]"

call "%L%" :bg r3 receiver 6401 10 "ocekivano=2000" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :bg sA sender 6400 10 1000 64 1 1 "cekanje=30000"
call "%L%" :bg sB sender 6400 10 1000 64 1 1 "cekanje=30000"
call "%L%" :wait_bg sA 60
call "%L%" :wait_bg sB 60
call "%L%" :wait_bg r3 60
call "%L%" :check "isti messageId: prvom posiljaocu svih 1000 isporuceno" "%WORK%\sA.out" "delivered=1000 failed=0 neocekivano=0"
call "%L%" :check "isti messageId: drugom posiljaocu svih 1000 isporuceno" "%WORK%\sB.out" "delivered=1000 failed=0 neocekivano=0"
call "%L%" :check "isti messageId: primalac dobio 2000 poruka" "%WORK%\r3.out" "primljeno=2000 razlicitih=1000 duplikata=1000 "

call "%L%" :run s4 sender 6400 11 5 32 1 1 "cekanje=20000" "dlq=2"
call "%L%" :check "bez primaoca: FAILED za 5 poruka i za 2 ponovo poslate" "%WORK%\s4.out" "delivered=0 failed=7 neocekivano=0"
call "%L%" :check_re "bez primaoca: FAILED tek posle 4*T" "%WORK%\s4.out" "notify_min_ms=[89][0-9][0-9][0-9] "
call "%L%" :check "bez primaoca: DLQ ima svih 5, i posle Resend-a" "%WORK%\s4.out" "DLQ kod=ok broj=5 ostecenih=0 ponovo_ok=2 posle=5"

rem Servis 2 se vraca pre 4*T: ponovljena slanja isporucuju poruke.
call "%L%" :stop_service 6401
call "%L%" :wait_log "servis 1 je otkrio prekid" "%LOG1%" "Veza sa servisom 2 je prekinuta" 1 10
call "%L%" :run s5 sender 6400 12 5 32 0 1
call "%L%" :check "bez veze: poruke bez potvrde dobijaju R_LINK_DOWN" "%WORK%\s5.out" "ok=0 unknown_queue=0 too_big=0 duplicate=0 no_buffer=0 not_found=0 already_subscribed=0 link_down=5 "
call "%L%" :bg s6 sender 6400 12 5 32 1 1 "cekanje=20000"
call :start2
if errorlevel 1 goto finish
call "%L%" :bg r6 receiver 6401 12 "ocekivano=5" "ukupno=60"
call "%L%" :wait_bg s6 60
call "%L%" :wait_bg r6 60
call "%L%" :check "prekid kraci od 4*T: svih 5 isporuceno" "%WORK%\s6.out" "delivered=5 failed=0 neocekivano=0"
call "%L%" :check "prekid kraci od 4*T: primalac dobio svih 5 tacno jednom" "%WORK%\r6.out" "primljeno=5 razlicitih=5 duplikata=0 "

rem Servis 2 se ne vraca: posiljalac dobija FAILED.
call "%L%" :stop_service 6401
call "%L%" :wait_log "servis 1 je otkrio drugi prekid" "%LOG1%" "Veza sa servisom 2 je prekinuta" 2 10
call "%L%" :run s7 sender 6400 12 3 32 1 1 "cekanje=20000" "dlq=0"
call "%L%" :check "prekid duzi od 4*T: FAILED za sve 3" "%WORK%\s7.out" "delivered=0 failed=3 neocekivano=0"
call "%L%" :check "prekid duzi od 4*T: poruke su u DLQ" "%WORK%\s7.out" "DLQ kod=ok broj=3 ostecenih=0 "

rem Posle restarta servisa 1 ID-jevi veza krecu iz pocetka: nove poruke nisu duplikati starih.
call "%L%" :stop_service 6400
call :start2
if errorlevel 1 goto finish
call "%L%" :bg r8 receiver 6401 10 "ocekivano=10" "mirovanje=60" "ukupno=60"
call :restart1
if errorlevel 1 goto finish
call "%L%" :run s8 sender 6400 10 5 32 1 1 "cekanje=20000"
call "%L%" :stop_service 6400
call :restart1
if errorlevel 1 goto finish
call "%L%" :run s9 sender 6400 10 5 32 1 1 "cekanje=20000"
call "%L%" :wait_bg r8 90
call "%L%" :check "pre restarta: svih 5 isporuceno" "%WORK%\s8.out" "delivered=5 failed=0 neocekivano=0"
call "%L%" :check "posle restarta: svih 5 isporuceno" "%WORK%\s9.out" "delivered=5 failed=0 neocekivano=0"
call "%L%" :check "posle restarta: primalac dobio i stare i nove poruke" "%WORK%\r8.out" "primljeno=10 razlicitih=5 "

call "%L%" :stop_service 6401
call "%L%" :check_value "servis 2 se ugasio uredno" "%SVC_EXIT%" "0"
call "%L%" :stop_service 6400
call "%L%" :check_value "servis 1 se ugasio uredno" "%SVC_EXIT%" "0"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%

:tok
set "A=%~1"
call "%L%" :bg ur%A% receiver 6401 10 "ocekivano=100" "ukupno=60"
call "%L%" :sleep 2
call "%L%" :run us%A% sender 6400 10 100 128 %A% 1 "cekanje=20000"
call "%L%" :wait_bg ur%A% 60
call "%L%" :check "needAck=%A%: svih 100 poruka prihvaceno" "%WORK%\us%A%.out" "poslato=100 ok=100 "
call "%L%" :check "needAck=%A%: primalac dobio svih 100 tacno jednom" "%WORK%\ur%A%.out" "primljeno=100 razlicitih=100 duplikata=0 neuredno=0 ostecenih=0 van_opsega=0"
if "%A%"=="1" call "%L%" :check "needAck=1: svih 100 isporuceno" "%WORK%\us1.out" "delivered=100 failed=0 neocekivano=0"
if "%A%"=="0" call "%L%" :check "needAck=0: nema obavestenja" "%WORK%\us0.out" "delivered=0 failed=0 neocekivano=0"
exit /b 0

:start1
set "MQS_ID=1"
set "MQS_LINK_PORT=7400"
set "MQS_PEER=-"
call "%L%" :start_service 6400 1
exit /b %errorlevel%

:start2
set "MQS_ID=2"
set "MQS_LINK_PORT=7400"
set "MQS_PEER=127.0.0.1"
call "%L%" :start_service 6401 10 11 12
exit /b %errorlevel%

:restart1
call :start1
if errorlevel 1 exit /b 1
call "%L%" :wait_log "veza je obnovljena posle pokretanja servisa 1" "%LOG1%" "Veza sa servisom 2 je uspostavljena" 1 10
exit /b 0
