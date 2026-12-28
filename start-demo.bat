@echo off
cd /d "%~dp0"
echo Starting live transaction stream, analyst workbench, Prometheus and Grafana.
echo Analyst workbench: http://localhost:8000
echo Grafana: http://localhost:3000 (admin / antifraud-demo)
docker compose -p antifraud-demo up --build
echo.
echo When finished, press any key to close this window.
pause >nul
