@echo off
title Servidor Flocorios
cd /d "%~dp0"
where node >nul 2>nul || (echo Instale o Node.js em https://nodejs.org e abra este arquivo de novo. & pause & exit /b)
echo Jogue neste PC em http://localhost:3000
node servidor.js
pause
