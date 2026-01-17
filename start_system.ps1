Write-Host "🚀 Starting Weather Streaming System (Powershell Only)..." -ForegroundColor Cyan

# 1. Start Producer
Write-Host "1. Starting Producer (Fetching Data)..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "$env:PYTHONPATH='.'; python producer/weather_producer.py"

# 2. Start Consumer (Analysis & Alerts)
Write-Host "2. Starting Consumer (Terminal Stats)..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "$env:PYTHONPATH='.'; python consumer/weather_consumer.py"

# 3. Start Storage Consumer (Saving to Delta Table)
Write-Host "3. Starting Storage Consumer (Saving Data)..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "$env:PYTHONPATH='.'; python consumer/storage_consumer.py"

Write-Host "`n✅ System Started!" -ForegroundColor Cyan
Write-Host "👉 Monitoring 3 active terminals..." -ForegroundColor Yellow
Write-Host "   - Producer: Getting data from WeatherAPI" -ForegroundColor Gray
Write-Host "   - Consumer: Displaying real-time stats & alerts" -ForegroundColor Gray
Write-Host "   - Storage:  Saving to /data/weather_delta_table" -ForegroundColor Gray
