@echo off
setlocal
if exist "%~dp0.tools\go\bin\go.exe" (
  set "PATH=%~dp0.tools\go\bin;%PATH%"
  set "GOCACHE=%~dp0.tools\cache"
  set "GOMODCACHE=%~dp0.tools\mod"
)
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File "%~dp0scripts\aws.ps1" %*
exit /b %ERRORLEVEL%
