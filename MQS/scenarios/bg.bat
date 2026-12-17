@echo off
rem Argumenti: oznaka, pa argumenti za TestApp. Izlaz i izlazni kod idu u WORK\oznaka.out i oznaka.rc
set "_tag=%~1"
shift
"%TESTAPP_EXE%" %1 %2 %3 %4 %5 %6 %7 %8 %9 > "%WORK%\%_tag%.out" 2>&1
>"%WORK%\%_tag%.rc" echo %errorlevel%