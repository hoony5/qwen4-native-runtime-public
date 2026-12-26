@echo off
setlocal
set "KIT=%~dp0."
set "STATE=%~dp0..\Qwen4-Native-Win64-128K.state"
set "MODELS=%~dp0..\Qwen4-models"
set "DOWNLOAD="
if /I "%~1"=="--download" (
 set "DOWNLOAD=--download"
) else (
 if not "%~1"=="" set "MODELS=%~1"
 if /I "%~2"=="--download" set "DOWNLOAD=--download"
)
"%~dp0qwen-runtime.exe" setup "%KIT%" "%MODELS%" "%STATE%" %DOWNLOAD%
exit /b %errorlevel%
