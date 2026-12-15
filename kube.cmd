@echo off
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File "%~dp0scripts\kubernetes.ps1" %*
exit /b %ERRORLEVEL%
