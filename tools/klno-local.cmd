@echo off
setlocal
python -B -X utf8 "%~dp0klno\local.py" %*
exit /b %errorlevel%
