@echo off
cd /d "%~dp0"
if not exist targets.json python make_targets.py
start "Layanan tiruan" cmd /k python services.py
timeout /t 2 /nobreak >nul
start "Worker-1" cmd /k python worker.py --name Worker-1 --port 6001 --processes 4 --lazy
start "Worker-2" cmd /k python worker.py --name Worker-2 --port 6002 --processes 4 --lazy
timeout /t 4 /nobreak >nul
start "Coordinator" cmd /k python coordinator.py --mode compare --processes 4 --ringkas
