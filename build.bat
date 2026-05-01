@echo off
REM ============================================================
REM  BUILD P2P Mensagens → p2p_mensagens.exe
REM  Execute este .bat na mesma pasta do p2p_mensagens.py
REM ============================================================

echo [1/3] Instalando dependencias...
pip install pystray pillow pyinstaller --quiet

echo [2/3] Gerando executavel...
pyinstaller ^
  --onefile ^
  --windowed ^
  --name "P2PMensagens" ^
  --icon NONE ^
  --add-data "." ^
  p2p_mensagens.py

echo [3/3] Pronto!
echo O executavel esta em: dist\P2PMensagens.exe
pause
