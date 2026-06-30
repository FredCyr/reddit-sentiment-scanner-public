# Date et heure de creation: 2026-06-30 11:45:00 -04:00
# Objectif: lancer le scanner sentiment depuis une copie publique nettoyee.
# Exemple:
#   run_sentiment_scanner.bat

@echo off
cd /d %~dp0
if not exist logs mkdir logs
if not exist logs\sentiment mkdir logs\sentiment
python .\sentiment_scanner\sentiment_scanner_v01.py --config .\sentiment_scanner\sentiment_config_v02.json --max-items 300 --alert-only >> logs\sentiment\sentiment_scanner.log 2>>&1
exit /b %ERRORLEVEL%
