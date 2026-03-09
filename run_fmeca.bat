@echo off
title FMECA Tool v4 - Crystalise Asset Management
color 0A

echo ============================================================
echo   FMECA Tool v4 - Crystalise Asset Management
echo ============================================================
echo.

:: Check if venv exists, create if not
if not exist "venv\Scripts\python.exe" (
    echo [1/3] Creating virtual environment...
    python -m venv venv
    echo [2/3] Installing packages...
    venv\Scripts\pip install -r requirements.txt --quiet
) else (
    echo [OK] Virtual environment found.
)

echo [3/3] Starting FMECA server...
echo.
echo   Server: http://localhost:5000
echo   Database: 10.109.118.164:5432/fmeca_prod
echo.
echo   Close this window to stop the server.
echo ============================================================
echo.

:: Wait a moment then open browser
start "" cmd /c "timeout /t 2 /nobreak >nul && start http://localhost:5000"

:: Run the app
venv\Scripts\python app.py
