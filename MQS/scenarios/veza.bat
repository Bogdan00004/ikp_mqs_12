@echo off
rem Veza izmedju dva servisa na istom racunaru: razmena spiskova redova, prekid i obnova sa
rem obe strane, i odbijanje veze kad isti ID reda postoji na oba servisa.
setlocal
set "L=%~dp0lib.bat"
call "%L%" :init
if errorlevel 1 exit /b 1
echo === Veza izmedju servisa ===
set "LOG1=%WORK%\mqs_6300.log"
set "LOG2=%WORK%\mqs_6301.log"

call :start1
if errorlevel 1 goto finish
call "%L%" :run v1 sender 6300 1 5 16 0
call "%L%" :check "servis 1 radi i bez drugog servisa" "%WORK%\v1.out" "ok=5 "
call :start2 10 11
if errorlevel 1 goto finish
call "%L%" :wait_log "servis 1 vidi redove servisa 2" "%LOG1%" "Veza sa servisom 2 je uspostavljena, udaljeni redovi (2): 10 11" 1 10
call "%L%" :wait_log "servis 2 vidi redove servisa 1" "%LOG2%" "Veza sa servisom 1 je uspostavljena, udaljeni redovi (3): 1 2 3" 1 10

call "%L%" :stop_service 6301
call "%L%" :check_value "servis 2 se ugasio uredno" "%SVC_EXIT%" "0"
call "%L%" :wait_log "servis 1 je otkrio prekid" "%LOG1%" "Veza sa servisom 2 je prekinuta" 1 10
call :start2 10 11
if errorlevel 1 goto finish
call "%L%" :wait_log "veza je obnovljena posle povratka servisa 2" "%LOG1%" "Veza sa servisom 2 je uspostavljena" 2 10

call "%L%" :stop_service 6300
call "%L%" :check_value "servis 1 se ugasio uredno" "%SVC_EXIT%" "0"
call "%L%" :wait_log "servis 2 je otkrio prekid" "%LOG2%" "Veza sa servisom 1 je prekinuta" 1 10
call :start1
if errorlevel 1 goto finish
call "%L%" :wait_log "veza je obnovljena posle povratka servisa 1" "%LOG2%" "Veza sa servisom 1 je uspostavljena" 2 10
call "%L%" :stop_service 6301
call "%L%" :check_value "servis 2 se ugasio uredno drugi put" "%SVC_EXIT%" "0"

call :start2 10 3
if errorlevel 1 goto finish
call "%L%" :wait_log "servis 1 odbija isti ID reda" "%LOG1%" "Veza je odbijena: isti ID reda postoji na oba servisa" 1 10
call "%L%" :wait_log "servis 2 odbija isti ID reda" "%LOG2%" "Veza je odbijena: isti ID reda postoji na oba servisa" 1 10
call "%L%" :stop_service 6301
call "%L%" :check_value "servis 2 se ugasio uredno posle odbijanja" "%SVC_EXIT%" "0"
call "%L%" :stop_service 6300
call "%L%" :check_value "servis 1 se ugasio uredno na kraju" "%SVC_EXIT%" "0"
call "%L%" :check_stopped "nijedan servis vise ne radi"

:finish
echo Neuspelo provera: %FAILS%
endlocal & exit /b %FAILS%

:start1
set "MQS_ID=1"
set "MQS_LINK_PORT=7300"
set "MQS_PEER=-"
call "%L%" :start_service 6300 1 2 3
exit /b %errorlevel%

:start2
set "MQS_ID=2"
set "MQS_LINK_PORT=7300"
set "MQS_PEER=127.0.0.1"
call "%L%" :start_service 6301 %1 %2
exit /b %errorlevel%
