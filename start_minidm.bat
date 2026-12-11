@echo off
setlocal
set "PYTHON_DLL="
set "PLATFORM="
for /f "tokens=1,* delims=|" %%A in ('python -c "import struct, sys; print(('x64' if struct.calcsize('P') == 8 else 'x86') + '|' + sys.base_prefix + r'\python%%d%%d.dll' %% sys.version_info[:2])"') do (
    set "PLATFORM=%%A"
    set "PYTHON_DLL=%%B"
)
if not exist "%PYTHON_DLL%" (
    echo MiniDM could not find the Python runtime. Check that Python is on PATH.
    exit /b 1
)
if not exist "%~dp0MiniDM.exe" (
    "%SystemRoot%\Microsoft.NET\Framework\v4.0.30319\csc.exe" /nologo /target:winexe /platform:%PLATFORM% /r:System.Windows.Forms.dll /win32icon:"%~dp0minidm.ico" /out:"%~dp0MiniDM.exe" "%~dp0MiniDM.cs"
    if errorlevel 1 exit /b 1
)
start "" "%~dp0MiniDM.exe" "%PYTHON_DLL%"
