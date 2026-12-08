@echo off
rem Build sentinel.exe with MSVC. Works from any folder and any shell.
setlocal
cd /d "%~dp0"

where cl >nul 2>nul
if not errorlevel 1 goto build

set "VSWHERE=%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe"
if not exist "%VSWHERE%" goto notfound
for /f "usebackq delims=" %%i in (`"%VSWHERE%" -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath`) do set "VSDIR=%%i"
if not defined VSDIR goto notfound
if not exist "%VSDIR%\VC\Auxiliary\Build\vcvars64.bat" goto notfound
call "%VSDIR%\VC\Auxiliary\Build\vcvars64.bat" >nul

:build
cl /nologo /std:c++17 /EHsc /O2 /W4 /permissive- main.cpp /Fe:sentinel.exe /link ws2_32.lib
exit /b %errorlevel%

:notfound
echo MSVC C++ build tools not found. Install Visual Studio Build Tools with "Desktop development with C++".
exit /b 1
