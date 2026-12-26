@echo off
setlocal
if "%~2"=="" (
 echo Usage: Build-Engine.cmd CLEAN_POLYSTRATA_SOURCE NEW_BUILD_DIR [canonical-rollback^|canonical-both]
 exit /b 2
)
if not "%~3"=="" if /I not "%~3"=="canonical-rollback" if /I not "%~3"=="canonical-both" exit /b 2
if not defined CUDA_PATH (
 echo Initialize VS x64 tools and set CUDA_PATH first.
 exit /b 2
)
where cl.exe >nul 2>nul || exit /b 2
where cmake.exe >nul 2>nul || exit /b 2
where ninja.exe >nul 2>nul || exit /b 2
if exist "%~2" (
 echo Build directory must not already exist.
 exit /b 2
)
for /f "delims=" %%H in ('git -C "%~1" rev-parse HEAD') do set "SOURCE_HEAD=%%H"
if not "%SOURCE_HEAD%"=="461eeedf3863208539302fe731624cfc2dbfd16e" exit /b 2
for /f "delims=" %%S in ('git -C "%~1" status --porcelain') do (
 echo Source worktree must be clean.
 exit /b 2
)
git -C "%~1" apply --check --whitespace=error "%~dp0..\engine\advanced-sampling-traced.patch" || exit /b 1
git -C "%~1" apply "%~dp0..\engine\advanced-sampling-traced.patch" || exit /b 1
git -C "%~1" apply --check "%~dp0..\engine\language-policy-host.patch" || exit /b 1
git -C "%~1" apply "%~dp0..\engine\language-policy-host.patch" || exit /b 1
rem Explicit research builds only. Default release sources are unchanged.
if not "%~3"=="" (
 git -C "%~1" apply --check --whitespace=error "%~dp0..\engine\basinkv-canonical-rollback.patch" || exit /b 1
 git -C "%~1" apply "%~dp0..\engine\basinkv-canonical-rollback.patch" || exit /b 1
)
if /I "%~3"=="canonical-both" (
 git -C "%~1" apply --check --whitespace=error "%~dp0..\engine\basinkv-canonical-prefill.patch" || exit /b 1
 git -C "%~1" apply "%~dp0..\engine\basinkv-canonical-prefill.patch" || exit /b 1
)
copy /y "%~dp0..\engine\language-policy\qwen4_policy.hpp" "%~1\engine\src\poly\qwen4_policy.hpp" >nul || exit /b 1
set "PATH=%CUDA_PATH%\bin\x64;%CUDA_PATH%\bin;%PATH%"
set "CL=/utf-8"
set "NVCC_PREPEND_FLAGS=-Xcompiler=/utf-8"
cmake -S "%~1\engine" -B "%~2" -G Ninja -DCMAKE_BUILD_TYPE=Release -DSTRATA_ENABLE_CUDA=ON -DSTRATA_BUILD_POLY=ON -DSTRATA_BUILD_TESTS=OFF -DSTRATA_NATIVE_EXPERTS=ON -DSTRATA_PORTABLE=ON -DSTRATA_Q6K_EXPERTS=ON -DCMAKE_CUDA_ARCHITECTURES=86-real -DCMAKE_CUDA_HOST_COMPILER=cl.exe || exit /b 1
cmake --build "%~2" --target strata-poly --parallel 3
exit /b %errorlevel%
