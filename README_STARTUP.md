
# Weather Streaming Application - Start Guide

This guide will help you start all components of the Weather Streaming application.

## Prerequisites
1. Ensure Kafka and Zookeeper are running.
2. Ensure you have the Python dependencies installed (`pip install fastapi uvicorn aiokafka kafka-python`).
3. Ensure you have Node.js installed for the frontend.

## One-Click Startup (Recommended)
You can simply run the provided PowerShell script to start everything:
```powershell
.\start_app.ps1
```

## Manual Startup
If you prefer to start components individually, open 4 separate terminals:

### 1. Producer (Fetches Weather Data)
```powershell
$env:PYTHONPATH="."; python producer/weather_producer.py
```

### 2. Consumer (Terminal Analytics)
```powershell
$env:PYTHONPATH="."; python consumer/weather_consumer.py
```

### 3. Dashboard Backend (API)
```powershell
cd dashboard/backend
$env:PYTHONPATH="..\..\"; python main.py
```
*Runs on http://localhost:8000*

### 4. Dashboard Frontend (UI)
```powershell
cd dashboard/frontend
npm run dev
```
*Runs on http://localhost:5173*
