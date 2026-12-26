@echo off
"%~dp0qwen-runtime.exe" run-native "%~dp0..\Qwen4-Native-Win64-128K.state" %*
exit /b %errorlevel%
