@echo off
powershell.exe -NoProfile -File "%~dp0Install.ps1" %*
exit /b %errorlevel%
