@echo off
cd /d "%~dp0"
docker compose -p antifraud-demo down
echo Demo services stopped. Results and source database are kept in this folder.
pause
