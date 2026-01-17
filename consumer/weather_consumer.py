import json
import logging
from kafka import KafkaConsumer
from datetime import datetime
import threading
import os
import sys
import pandas as pd
from dotenv import load_dotenv

# Setup paths using absolute path of the script
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(script_dir)
sys.path.append(project_root)

# Load env from config directory in project root
load_dotenv(os.path.join(project_root, 'config', '.env'))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class WeatherDataConsumer:
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BROKER', 'localhost:9092')
        self.topic_raw = os.getenv('TOPIC_RAW_WEATHER', 'raw-weather')
        self.topic_alerts = os.getenv('TOPIC_WEATHER_ALERTS', 'weather-alerts')
        
        # Statistics
        self.message_count = 0
        self.cities_received = set()
        self.weather_history = []  # List to store weather data for statistics
        
        # Color codes for terminal output
        self.colors = {
            'RED': '\033[91m',
            'ORANGE': '\033[93m',
            'YELLOW': '\033[33m',
            'GREEN': '\033[92m',
            'BLUE': '\033[94m',
            'CYAN': '\033[96m',
            'RESET': '\033[0m',
            'BOLD': '\033[1m'
        }
        
        # Initialize consumers
        self.weather_consumer = KafkaConsumer(
            self.topic_raw,
            bootstrap_servers=self.bootstrap_servers,
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.alerts_consumer = KafkaConsumer(
            self.topic_alerts,
            bootstrap_servers=self.bootstrap_servers,
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        logger.info(f"Initialized consumers for topics: {self.topic_raw}, {self.topic_alerts}")
    
    def get_temp_color(self, temp):
        """Get color based on temperature"""
        if temp < 0:
            return self.colors['CYAN']  # Blue for cold
        elif temp < 10:
            return self.colors['BLUE']
        elif temp < 20:
            return self.colors['GREEN']
        elif temp < 30:
            return self.colors['YELLOW']
        else:
            return self.colors['RED']  # Red for hot
    
    def display_weather_data(self, data):
        """Display formatted weather data with colors"""
        self.message_count += 1
        city = data['city']
        self.cities_received.add(city)
        self.weather_history.append(data)
        
        # Keep history manageable (last 1000 records)
        if len(self.weather_history) > 1000:
            self.weather_history.pop(0)
        
        temp_color = self.get_temp_color(data['temperature'])
        source_color = self.colors['GREEN'] if data.get('data_source') == 'weatherapi.com' else self.colors['YELLOW']
        
        print(f"\n{self.colors['BOLD']}{'='*70}")
        print(f"🌤️  WEATHER UPDATE #{self.message_count}")
        print(f"{'='*70}{self.colors['RESET']}")
        
        print(f"📍 {self.colors['BOLD']}{city}{self.colors['RESET']}, {data.get('country', 'N/A')}")
        print(f"   📍 Coordinates: {data.get('latitude', 'N/A'):.2f}, {data.get('longitude', 'N/A'):.2f}")
        
        print(f"\n   🌡️  Temperature: {temp_color}{data['temperature']}°C{self.colors['RESET']}")
        print(f"      Feels like: {data.get('feels_like', 'N/A')}°C")
        
        print(f"   💧 Humidity: {data['humidity']}%")
        print(f"   📊 Pressure: {data['pressure']} hPa")
        
        print(f"   💨 Wind: {data['wind_speed']:.1f} m/s {data.get('wind_direction', '')}")
        if data.get('gust_speed', 0) > 0:
            print(f"      Gusts: {data['gust_speed']:.1f} m/s")
        
        print(f"   ☁️  Conditions: {data.get('conditions', 'N/A')}")
        print(f"      Cloud cover: {data.get('cloud_cover', 'N/A')}%")
        
        if 'visibility' in data:
            vis_km = data['visibility'] / 1000
            print(f"   👁️  Visibility: {vis_km:.1f} km")
        
        if 'uv_index' in data:
            uv = data['uv_index']
            uv_color = self.colors['RED'] if uv > 8 else self.colors['YELLOW'] if uv > 5 else self.colors['GREEN']
            print(f"   ☀️  UV Index: {uv_color}{uv}{self.colors['RESET']}")
        
        print(f"\n   📡 Source: {source_color}{data.get('data_source', 'unknown').upper()}{self.colors['RESET']}")
        print(f"   ⚡ Fetch time: {data.get('fetch_time', 'N/A')}s")
        print(f"   🕐 Updated: {data.get('last_updated', data.get('timestamp', 'N/A'))}")
        print(f"   📅 Local time: {data.get('localtime', 'N/A')}")
        
        print(f"\n{self.colors['BOLD']}{'='*70}{self.colors['RESET']}")
        
        # Show summary every 10 messages
        if self.message_count % 10 == 0:
            self.display_summary()
    
    def display_alert(self, alert):
        """Display weather alerts with appropriate colors"""
        level = alert.get('level', 'INFO')
        
        if level == 'RED':
            color = self.colors['RED'] + self.colors['BOLD']
            icon = "🚨🚨🚨"
        elif level == 'ORANGE':
            color = self.colors['ORANGE'] + self.colors['BOLD']
            icon = "⚠️⚠️"
        elif level == 'YELLOW':
            color = self.colors['YELLOW']
            icon = "⚠️"
        else:
            color = self.colors['BLUE']
            icon = "ℹ️"
        
        print(f"\n{color}{'='*70}")
        print(f"{icon} WEATHER ALERT - LEVEL {level} {icon}")
        print(f"{'='*70}{self.colors['RESET']}")
        
        print(f"{color}📍 Location: {alert['city']}")
        print(f"📢 Type: {alert['type'].replace('_', ' ')}")
        print(f"💬 Message: {alert['message']}")
        print(f"📊 Current: {alert['value']} {alert.get('unit', '')}")
        print(f"🎯 Threshold: {alert['threshold']} {alert.get('unit', '')}")
        
        if 'advice' in alert:
            print(f"💡 Advice: {alert['advice']}")
        
        print(f"🕐 Time: {alert['timestamp']}")
        print(f"{'='*70}{self.colors['RESET']}\n")
    
    def display_summary(self):
        """Display summary statistics"""
        print(f"\n{self.colors['CYAN']}{'='*60}")
        print("📈 CONSUMER SUMMARY")
        print("="*60)
        print(f"Total messages received: {self.message_count}")
        print(f"Cities tracked: {len(self.cities_received)}")
        print(f"Last update: {datetime.now().strftime('%H:%M:%S')}")
        
        if self.weather_history:
            try:
                df = pd.DataFrame(self.weather_history)
                print(f"\n{self.colors['BOLD']}📊 DESCRIPTIVE STATISTICS (Last {len(df)} records):{self.colors['RESET']}")
                
                # Select numerical columns for analysis
                numeric_cols = ['temperature', 'humidity', 'wind_speed', 'pressure', 'visibility', 'uv_index']
                # Filter only columns that exist in the dataframe
                cols_to_analyze = [col for col in numeric_cols if col in df.columns]
                
                if cols_to_analyze:
                    stats = df[cols_to_analyze].describe()
                    print(stats)
                    
                    # Highlight hottest city
                    max_temp_idx = df['temperature'].idxmax()
                    hottest_city = df.loc[max_temp_idx, 'city']
                    max_temp = df.loc[max_temp_idx, 'temperature']
                    
                    # Highlight coldest city
                    min_temp_idx = df['temperature'].idxmin()
                    coldest_city = df.loc[min_temp_idx, 'city']
                    min_temp = df.loc[min_temp_idx, 'temperature']
                    
                    print(f"\n🌡️  Hottest: {hottest_city} ({max_temp}°C)")
                    print(f"❄️  Coldest: {coldest_city} ({min_temp}°C)")
            except Exception as e:
                logger.error(f"Error calculating statistics: {e}")
                
        print("="*60 + f"{self.colors['RESET']}\n")
    
    def consume_weather(self):
        """Consume weather data"""
        logger.info(f"Starting weather consumer on topic: {self.topic_raw}")
        
        for message in self.weather_consumer:
            try:
                self.display_weather_data(message.value)
            except Exception as e:
                logger.error(f"Error processing message: {e}")
    
    def consume_alerts(self):
        """Consume weather alerts"""
        logger.info(f"Starting alerts consumer on topic: {self.topic_alerts}")
        
        for message in self.alerts_consumer:
            try:
                self.display_alert(message.value)
            except Exception as e:
                logger.error(f"Error processing alert: {e}")
    
    def run(self):
        """Run both consumers"""
        import threading
        
        print(f"\n{self.colors['BOLD']}{'='*70}")
        print("🚀 WEATHER STREAMING CONSUMER STARTED")
        print("="*70)
        print("Waiting for real-time weather data...")
        print("Press Ctrl+C to stop")
        print("="*70 + f"{self.colors['RESET']}\n")
        
        # Start consumers in separate threads
        weather_thread = threading.Thread(target=self.consume_weather, daemon=True)
        alerts_thread = threading.Thread(target=self.consume_alerts, daemon=True)
        
        weather_thread.start()
        alerts_thread.start()
        
        try:
            weather_thread.join()
            alerts_thread.join()
        except KeyboardInterrupt:
            print(f"\n{self.colors['YELLOW']}Shutting down consumers...{self.colors['RESET']}")
            self.display_summary()
            self.weather_consumer.close()
            self.alerts_consumer.close()

if __name__ == "__main__":
    consumer = WeatherDataConsumer()
    consumer.run()