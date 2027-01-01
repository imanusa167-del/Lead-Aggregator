@echo off
cd /d "%~dp0"
title Lead Aggregator
echo.
echo ========================================
echo   LEAD AGGREGATOR - lead search
echo ========================================
echo   BUILD: phase39-forge9-lossless-final (lossless density hardening)
echo.

rem Candidate LCR3/LCR4 lanes are opt-in evidence modes, not serving truth.
set "LEAD_AGGREGATOR_LCR3_SHADOW_WRITE=0"
set "LEAD_AGGREGATOR_LCR4_SHADOW_WRITE=0"

python -c "import flask, openpyxl, brotli" >nul 2>&1
if errorlevel 1 (
  echo Installing Python dependencies...
  python -m pip install -r requirements.txt
  if errorlevel 1 (
    echo Dependency installation failed.
    pause
    exit /b 1
  )
)

rem Use a separate port so an older server on port 5000 cannot hide this build.
set "PORT=5010"

rem Stop an older Lead Aggregator server still listening on this port.
for /f "tokens=5" %%P in ('netstat -ano ^| findstr ":5010 " ^| findstr LISTENING') do (
  echo Stopping old server on port 5010 ^(PID %%P^)...
  taskkill /PID %%P /F >nul 2>&1
)

rem The browser opens once HTTP liveness answers. The page shows storage
rem validation progress and keeps search disabled until the snapshot is ready.
start "" /min python tools\wait_and_open.py "http://127.0.0.1:5010/api/healthz" "http://localhost:5010"

echo Starting the server. The browser will open when HTTP responds.
echo The page will show integrity-check progress and unlock search when ready.
echo The first start of a new database may run a one-time integrity check.
echo Later starts reuse the validated immutable snapshot.
echo Press Ctrl+C or close this window to stop.
echo.
python -m phase1.http
echo.
echo Server stopped (exit code %errorlevel%). If it exited right away,
echo make a photo of this window and send it over.
pause
