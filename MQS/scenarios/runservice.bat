@echo off
rem Argumenti: fajl za zaustavljanje, log servisa, fajl sa izlaznim kodom. Argumenti servisa su u MQS_ARGS.
call "%~dp0waitstop.bat" "%~1" | "%MQS_EXE%" %MQS_ARGS% > "%~2" 2>&1
>"%~3" echo %errorlevel%