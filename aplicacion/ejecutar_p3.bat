@echo off
chcp 65001 >nul
set PYTHONIOENCODING=utf-8
cd /d "%~dp0"
set "ACT="
for %%P in ("%USERPROFILE%\anaconda3" "%USERPROFILE%\miniconda3" "%ProgramData%\anaconda3" "%ProgramData%\miniconda3" "C:\anaconda3") do if exist "%%~P\Scripts\activate.bat" if not defined ACT set "ACT=%%~P\Scripts\activate.bat"
if not defined ACT (
  echo No encuentro Anaconda en las carpetas habituales. Abre Anaconda PowerShell Prompt y ejecuta a mano:
  echo   conda activate aplicacion2026 ^& pip install yfinance ^& python main.py p3_clase1
  pause
  exit /b 1
)
call "%ACT%" aplicacion2026
echo Instalando yfinance si hace falta...
pip install yfinance
echo.
echo Ejecutando la Practica 3 (unos 6 minutos). La salida se guarda en salida_streaming_clase1.txt
python main.py p3_clase1 > salida_streaming_clase1.txt 2>&1
echo.
echo Terminado. Revisa salida_streaming_clase1.txt
pause
