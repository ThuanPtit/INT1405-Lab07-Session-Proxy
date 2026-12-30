@echo off
chcp 65001 > nul
title LAB CLIENT-CENTRIC SESSION PROXY (LECTURE 06-07)
cd /d "%~dp0"
echo ====================================================================
echo   DANG CHAY MO PHONG CLIENT-CENTRIC SESSION PROXY (S1, S2, S3)
echo ====================================================================
echo.
python run_demo.py
echo.
echo ====================================================================
echo   DANG CHAY BO KIEM THU TU DONG (UNIT TESTS)
echo ====================================================================
echo.
python test_session_proxy.py
echo.
echo ====================================================================
echo   HOAN TAT. NHAN PHIM BAT KY DE DONG CUA SO.
echo ====================================================================
pause > nul
