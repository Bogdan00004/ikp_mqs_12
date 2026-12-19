@echo off
rem Zajednicke funkcije scenarija. Poziv: call lib.bat :funkcija argumenti
rem Argumenti koji sadrze = moraju da budu pod navodnicima.
set "SCN_DIR=%~dp0"
call %*
exit /b %errorlevel%

:init
if not defined MQS_BIN set "MQS_BIN=%SCN_DIR%..\x64\Debug"
set "MQS_EXE=%MQS_BIN%\Mqs.exe"
set "TESTAPP_EXE=%MQS_BIN%\TestApp.exe"
set "WORK=%TEMP%\mqs_scenarios"
set "FAILS=0"
if not exist "%MQS_EXE%" echo Nema %MQS_EXE% & exit /b 1
if not exist "%TESTAPP_EXE%" echo Nema %TESTAPP_EXE% & exit /b 1
if not exist "%WORK%" mkdir "%WORK%"
tasklist /fi "imagename eq Mqs.exe" | findstr /i "Mqs.exe" >nul
if not errorlevel 1 echo Mqs.exe vec radi, zatvori ga pa pokreni scenario ponovo & exit /b 1
exit /b 0

rem sleep: pauza u sekundama
:sleep
set /a "_p=%~1+1"
ping -n %_p% 127.0.0.1 >nul
exit /b 0

rem start_service: argumenti port i idRedova; podrazumevano servis 1 bez drugog servisa, port veze je port+1000
rem Za dva servisa: MQS_ID je ID servisa, MQS_LINK_PORT port veze, MQS_PEER adresa drugog servisa
rem T u milisekundama je MQS_T_MS, podrazumevano 5000
:start_service
set "PORT=%~1"
set /a "LINKPORT=PORT+1000"
if defined MQS_LINK_PORT set "LINKPORT=%MQS_LINK_PORT%"
set "SVC_ID=1"
if defined MQS_ID set "SVC_ID=%MQS_ID%"
set "PEER=-"
if defined MQS_PEER set "PEER=%MQS_PEER%"
shift
set "QUEUES="
:start_next
if "%~1"=="" goto start_go
set "QUEUES=%QUEUES% %~1"
shift
goto start_next
:start_go
set "T_MS=5000"
if defined MQS_T_MS set "T_MS=%MQS_T_MS%"
set "MQS_ARGS=%SVC_ID% %T_MS% %PORT% %LINKPORT% %PEER%%QUEUES%"
del "%WORK%\stop_%PORT%.flag" "%WORK%\mqs_%PORT%.log" "%WORK%\mqs_%PORT%.exit" >nul 2>&1
start "" /b cmd /c ""%SCN_DIR%runservice.bat" "%WORK%\stop_%PORT%.flag" "%WORK%\mqs_%PORT%.log" "%WORK%\mqs_%PORT%.exit""
call :wait_listen %PORT%
if errorlevel 1 goto start_fail
echo Servis slusa na portu %PORT%
exit /b 0
:start_fail
echo FAIL servis ne slusa na portu %PORT%
set /a FAILS+=1
exit /b 1

:wait_listen
set /a "_n=0"
:listen_loop
netstat -ano | findstr /R /C:":%~1 .*LISTENING" >nul
if not errorlevel 1 exit /b 0
set /a "_n+=1"
if %_n% GEQ 30 exit /b 1
ping -n 2 127.0.0.1 >nul
goto listen_loop

rem stop_service: argument port; gasi servis kao Enter i ceka izlazni kod u SVC_EXIT
:stop_service
>"%WORK%\stop_%~1.flag" echo stop
set /a "_n=0"
:stop_loop
if exist "%WORK%\mqs_%~1.exit" goto stop_done
set /a "_n+=1"
if %_n% GEQ 40 goto stop_timeout
ping -n 2 127.0.0.1 >nul
goto stop_loop
:stop_timeout
echo FAIL servis se nije ugasio u roku od 40 s
set /a FAILS+=1
set "SVC_EXIT=-1"
taskkill /f /im Mqs.exe >nul 2>&1
exit /b 1
:stop_done
set /p SVC_EXIT=<"%WORK%\mqs_%~1.exit"
exit /b 0

rem run: argumenti oznaka i argumenti za TestApp; pokrece i ceka, izlaz ide u WORK\oznaka.out, izlazni kod u RC
:run
set "_tag=%~1"
shift
"%TESTAPP_EXE%" %1 %2 %3 %4 %5 %6 %7 %8 %9 > "%WORK%\%_tag%.out" 2>&1
set "RC=%errorlevel%"
type "%WORK%\%_tag%.out"
exit /b 0

rem bg: isto kao run, ali u pozadini
:bg
set "_tag=%~1"
shift
del "%WORK%\%_tag%.out" "%WORK%\%_tag%.rc" >nul 2>&1
start "" /b cmd /c ""%SCN_DIR%bg.bat" "%_tag%" %1 %2 %3 %4 %5 %6 %7 %8 %9"
exit /b 0

rem wait_bg: argumenti oznaka i najvise sekundi; ceka kraj procesa iz bg, izlazni kod u BG_RC
:wait_bg
set /a "_n=0"
:wait_bg_loop
if exist "%WORK%\%~1.rc" goto wait_bg_done
set /a "_n+=1"
if %_n% GEQ %~2 goto wait_bg_timeout
ping -n 2 127.0.0.1 >nul
goto wait_bg_loop
:wait_bg_timeout
echo FAIL %~1 se nije zavrsio u roku od %~2 s
set /a FAILS+=1
set "BG_RC=-1"
exit /b 1
:wait_bg_done
set /p BG_RC=<"%WORK%\%~1.rc"
type "%WORK%\%~1.out"
exit /b 0

rem check: argumenti naziv, fajl i tekst; tekst mora da postoji u fajlu
:check
findstr /C:%3 "%~2" >nul
if errorlevel 1 goto check_fail
echo PASS %~1
exit /b 0
:check_fail
echo FAIL %~1: u %~2 nema %3
set /a FAILS+=1
exit /b 1

rem check_re: isto kao check, ali tekst je regularni izraz
:check_re
findstr /R /C:%3 "%~2" >nul
if errorlevel 1 goto check_re_fail
echo PASS %~1
exit /b 0
:check_re_fail
echo FAIL %~1: u %~2 nema %3
set /a FAILS+=1
exit /b 1

rem wait_log: argumenti naziv, fajl, tekst, broj redova sa tekstom i najvise sekundi; ceka da se pojave
:wait_log
set /a "_n=0"
:wait_log_loop
set /a "_c=0"
for /f "delims=" %%c in ('findstr /C:%3 "%~2"') do set /a "_c+=1"
if %_c% GEQ %~4 goto wait_log_ok
set /a "_n+=1"
if %_n% GEQ %~5 goto wait_log_fail
ping -n 2 127.0.0.1 >nul
goto wait_log_loop
:wait_log_fail
echo FAIL %~1: u %~2 nema %3 (%~4 puta)
set /a FAILS+=1
exit /b 1
:wait_log_ok
echo PASS %~1
exit /b 0

rem value: argumenti promenljiva, fajl i kljuc; upisuje vrednost iz "kljuc=vrednost", ili -1 ako je nema
:value
set "%~1=-1"
set "_prev="
for /f "usebackq delims=" %%l in ("%~2") do for %%t in (%%l) do call :value_token "%~1" "%~3" "%%t"
exit /b 0
:value_token
if "%_prev%"=="%~2" set "%~1=%~3"
set "_prev=%~3"
exit /b 0

rem check_value: argumenti naziv, stvarna vrednost i ocekivana vrednost
:check_value
if "%~2"=="%~3" goto check_value_ok
echo FAIL %~1: dobijeno "%~2", ocekivano "%~3"
set /a FAILS+=1
exit /b 1
:check_value_ok
echo PASS %~1
exit /b 0

rem check_stopped: servis vise ne sme da radi
:check_stopped
tasklist /fi "imagename eq Mqs.exe" | findstr /i "Mqs.exe" >nul
if errorlevel 1 goto check_stopped_ok
echo FAIL %~1: Mqs.exe jos radi
set /a FAILS+=1
exit /b 1
:check_stopped_ok
echo PASS %~1
exit /b 0

:kill_testapp
taskkill /f /im TestApp.exe >nul 2>&1
exit /b 0