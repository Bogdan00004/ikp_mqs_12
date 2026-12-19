@echo off
rem Pokrece sve scenarije redom i ispisuje zbir neuspelih provera.
setlocal
set "D=%~dp0"
set /a "TOTAL=0"
for %%S in (servis osnovni_tokovi greske redosled isti_messageid potvrde_lokalno dlq veza udaljeni_red izlazni_bafer ack_pre_roka duplikati gasenje) do call :one %%S
echo.
echo Ukupno neuspelih provera: %TOTAL%
endlocal & exit /b %TOTAL%

:one
call "%D%%~1.bat"
set /a "TOTAL+=%errorlevel%"
echo.
exit /b 0