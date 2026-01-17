Write-Host "🚀 Starting Weather Streaming Application..." -ForegroundColor Cyan

# 1. Start Producer
Write-Host "1. Starting Producer..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "$env:PYTHONPATH='.'; python producer/weather_producer.py"

# 2. Start Consumer (Terminal View)
Write-Host "2. Starting Consumer (Terminal)..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "$env:PYTHONPATH='.'; python consumer/weather_consumer.py"

# 3. Start Storage Consumer (Delta Lake)
Write-Host "3. Starting Storage Consumer (Delta Lake)..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "$env:PYTHONPATH='.'; python consumer/storage_consumer.py"

# 4. Start Backend
Write-Host "4. Starting Dashboard Backend..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd dashboard/backend; $env:PYTHONPATH='..\..\'; python main.py"

# Wait a moment for backend to initialize
Start-Sleep -Seconds 3

# 5. Start Frontend
Write-Host "5. Starting Dashboard Frontend..." -ForegroundColor Green
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd dashboard/frontend; node node_modules/vite/bin/vite.js"

Write-Host "`n✅ All components started!" -ForegroundColor Cyan
Write-Host "👉 Dashboard: http://localhost:5173" -ForegroundColor Yellow
Write-Host "👉 Backend API: http://localhost:8000" -ForegroundColor Yellow
Write-Host "👉 Data Storage: /data/weather_delta_table (Parquet/Delta)" -ForegroundColor Yellow
