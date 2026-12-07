@echo off
cd /d "%~dp0"
title TeleFreight (close this window to stop it)
echo Starting TeleFreight on http://127.0.0.1:8790 ...
echo Close this window to stop TeleFreight.
".venv\Scripts\python.exe" run.py
pause
