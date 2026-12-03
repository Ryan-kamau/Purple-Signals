@echo off
cd /d "%~dp0.."

if not exist logs mkdir logs

:: Generate date-based log filename
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyy-MM-dd"') do set "LOG_DATE=%%i"

set "LOG_FILE=logs\alerts_%LOG_DATE%.log"

:: Delete logs older than 8 days
powershell -NoProfile -Command "Get-ChildItem -Path 'logs' -Filter 'alerts_*.log' -File | Where-Object { $_.LastWriteTime -lt (Get-Date).AddDays(-8) } | Remove-Item -Force"

:: Record scheduler execution
echo. >> "%LOG_FILE%"
echo ===== STARTED: %date% %time% ===== >> "%LOG_FILE%"

venv\Scripts\python.exe -m scripts.alert_scheduler >> "%LOG_FILE%" 2>&1

set "EXIT_CODE=%ERRORLEVEL%"

echo ===== FINISHED: %date% %time% | EXIT CODE: %EXIT_CODE% ===== >> "%LOG_FILE%"

exit /b %EXIT_CODE%
