@echo off
chcp 65001 >nul
title 信号前线 · 局域网联机服务器
cd /d "%~dp0"

set "PY="
where py >nul 2>nul && set "PY=py -3"
if not defined PY (
  where python >nul 2>nul && set "PY=python"
)
if not defined PY (
  echo.
  echo [错误] 没有找到 Python。请先安装 Python 3.8 或更高版本：
  echo        https://www.python.org/downloads/
  echo        安装时请勾选 "Add Python to PATH"，然后重新双击本脚本。
  echo.
  pause
  exit /b 1
)

echo 正在启动局域网联机服务器（关闭本窗口即停止服务）...
echo.
%PY% "%~dp0sf_lan_server.py" %*
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" (
  echo.
  echo 服务器已退出，返回码 %RC%。
  pause
)
