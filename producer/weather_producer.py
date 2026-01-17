import json
import time
import logging
from datetime import datetime, timedelta
import os
import sys
from dotenv import load_dotenv

# Setup paths using absolute path of the script
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(script_dir)
sys.path.append(project_root)

# Load environment variables
load_dotenv(os.path.join(project_root, 'config', '.env'))

from kafka import KafkaProducer
from utils.weather_api import WeatherAPI
from utils.kafka_manager import setup_kafka_topics

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class WeatherDataProducer:
    def __init__(self):
        # Load configuration
        self.bootstrap_servers = os.getenv('KAFKA_BROKER', 'localhost:9092')
        self.topic_raw = os.getenv('TOPIC_RAW_WEATHER', 'raw-weather')
        self.topic_alerts = os.getenv('TOPIC_WEATHER_ALERTS', 'weather-alerts')
        self.topic_analytics = os.getenv('TOPIC_WEATHER_ANALYTICS', 'weather-analytics')
        self.poll_interval = int(os.getenv('POLL_INTERVAL', 30))
        
        # Initialize Weather API
        self.weather_api = WeatherAPI()
        
        # Load cities
        self.cities = self.load_cities()
        
        # Statistics
        self.stats = {
            'total_requests': 0,
            'api_requests': 0,
            'mock_requests': 0,
            'last_reset': datetime.now(),
            'errors': 0
        }
        
        # Initialize Kafka Producer
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None,
            acks='all',
            retries=3,
            compression_type='gzip',
            max_request_size=10485760,  # 10MB
            linger_ms=100  # Wait 100ms for batching
        )
        
        logger.info(f"Weather Producer initialized for {len(self.cities)} cities")
        logger.info(f"Using {'REAL API' if not self.weather_api.use_mock else 'MOCK'} data")
    
    def load_cities(self):
        """Load cities from config file"""
        try:
            config_path = os.path.join(project_root, 'config', 'cities.json')
            with open(config_path, 'r') as f:
                data = json.load(f)
                return data['cities']
        except FileNotFoundError:
            logger.error(f"Config file not found at {config_path}!")
            # Default cities if config not found
            return [
                {"name": "New York", "country": "US"},
                {"name": "London", "country": "UK"}
            ]
    
    def check_alerts(self, weather_data):
        """Check for weather alerts based on conditions"""
        alerts = []
        city = weather_data['city']
        
        # Temperature alerts
        if weather_data['temperature'] > 35:
            alerts.append({
                'type': 'HEAT_WARNING',
                'level': 'RED',
                'city': city,
                'message': f"⚠️ HEAT WARNING: {city} is {weather_data['temperature']}°C",
                'value': weather_data['temperature'],
                'threshold': 35,
                'unit': '°C',
                'timestamp': datetime.utcnow().isoformat(),
                'advice': 'Stay hydrated, avoid direct sun'
            })
        elif weather_data['temperature'] > 30:
            alerts.append({
                'type': 'HIGH_TEMPERATURE',
                'level': 'ORANGE',
                'city': city,
                'message': f"🌡️ High temperature in {city}: {weather_data['temperature']}°C",
                'value': weather_data['temperature'],
                'threshold': 30,
                'unit': '°C',
                'timestamp': datetime.utcnow().isoformat()
            })
        
        if weather_data['temperature'] < 0:
            alerts.append({
                'type': 'FREEZING_TEMPERATURE',
                'level': 'RED',
                'city': city,
                'message': f"❄️ FREEZING in {city}: {weather_data['temperature']}°C",
                'value': weather_data['temperature'],
                'threshold': 0,
                'unit': '°C',
                'timestamp': datetime.utcnow().isoformat(),
                'advice': 'Watch for ice, dress warmly'
            })
        
        # Wind alerts
        if weather_data['wind_speed'] > 15:
            alerts.append({
                'type': 'HIGH_WIND',
                'level': 'ORANGE',
                'city': city,
                'message': f"💨 Strong wind in {city}: {weather_data['wind_speed']:.1f} m/s",
                'value': weather_data['wind_speed'],
                'threshold': 15,
                'unit': 'm/s',
                'timestamp': datetime.utcnow().isoformat()
            })
        
        # Visibility alerts
        if weather_data.get('visibility', 10000) < 1000:
            alerts.append({
                'type': 'LOW_VISIBILITY',
                'level': 'YELLOW',
                'city': city,
                'message': f"🌫️ Low visibility in {city}: {weather_data['visibility']/1000:.1f} km",
                'value': weather_data['visibility'],
                'threshold': 1000,
                'unit': 'meters',
                'timestamp': datetime.utcnow().isoformat(),
                'advice': 'Drive carefully, use fog lights'
            })
        
        # UV Index alerts
        if weather_data.get('uv_index', 0) > 8:
            alerts.append({
                'type': 'HIGH_UV',
                'level': 'RED',
                'city': city,
                'message': f"☀️ Extreme UV in {city}: UV Index {weather_data['uv_index']}",
                'value': weather_data['uv_index'],
                'threshold': 8,
                'unit': 'UV Index',
                'timestamp': datetime.utcnow().isoformat(),
                'advice': 'Use SPF 50+ sunscreen, seek shade'
            })
        
        return alerts
    
    def produce_weather_data(self):
        """Fetch and produce weather data for all cities"""
        logger.info(f"Starting weather data collection for {len(self.cities)} cities")
        
        for idx, city_info in enumerate(self.cities):
            city_name = city_info['name']
            country = city_info.get('country', '')
            
            try:
                # Get weather data
                start_time = time.time()
                weather_data = self.weather_api.get_weather(city_name, country)
                fetch_time = time.time() - start_time
                
                if not weather_data:
                    logger.warning(f"Failed to fetch weather data for {city_name}")
                    self.stats['errors'] += 1
                    continue

                # Update statistics
                self.stats['total_requests'] += 1
                if weather_data.get('data_source') == 'weatherapi.com':
                    self.stats['api_requests'] += 1
                else: 
                    # Should not happen anymore as we removed mock
                    self.stats['mock_requests'] += 1
                
                # Add metadata
                weather_data['fetch_time'] = round(fetch_time, 3)
                weather_data['batch_id'] = datetime.now().strftime("%Y%m%d%H%M")
                weather_data['sequence_id'] = self.stats['total_requests']
                
                # Send to raw weather topic
                self.producer.send(
                    topic=self.topic_raw,
                    key=city_name,
                    value=weather_data,
                    timestamp_ms=int(time.time() * 1000)
                )
                
                logger.info(
                    f"[{idx+1}/{len(self.cities)}] {city_name}: "
                    f"{weather_data['temperature']}°C, "
                    f"{weather_data['conditions']} "
                    f"({weather_data.get('data_source', 'unknown')}) "
                    f"[{fetch_time:.2f}s]"
                )
                
                # Check and send alerts
                alerts = self.check_alerts(weather_data)
                for alert in alerts:
                    self.producer.send(
                        topic=self.topic_alerts,
                        value=alert
                    )
                    logger.warning(f"🚨 Alert for {city_name}: {alert['message']}")
                
                # Send analytics data
                analytics_data = {
                    'city': city_name,
                    'temperature': weather_data['temperature'],
                    'humidity': weather_data['humidity'],
                    'wind_speed': weather_data['wind_speed'],
                    'timestamp': datetime.utcnow().isoformat(),
                    'data_source': weather_data.get('data_source', 'unknown'),
                    'poll_interval': self.poll_interval
                }
                
                self.producer.send(
                    topic=self.topic_analytics,
                    value=analytics_data
                )
                
                # Rate limiting for real API calls (respect free tier limits)
                if not self.weather_api.use_mock and self.weather_api.api_key:
                    # Free tier: ~1 request per second average to stay under 1M/month
                    time.sleep(1.5)
                else:
                    # Mock data - faster
                    time.sleep(0.2)
                
            except Exception as e:
                self.stats['errors'] += 1
                logger.error(f"Error processing {city_name}: {str(e)}")
                time.sleep(2)  # Wait longer on error
    
    def print_statistics(self):
        """Print current statistics"""
        now = datetime.now()
        elapsed = (now - self.stats['last_reset']).total_seconds()
        
        print("\n" + "="*60)
        print("📊 PRODUCER STATISTICS")
        print("="*60)
        print(f"Total requests: {self.stats['total_requests']}")
        print(f"API requests: {self.stats['api_requests']}")
        print(f"Mock requests: {self.stats['mock_requests']}")
        print(f"Errors: {self.stats['errors']}")
        
        if elapsed > 0:
            req_per_sec = self.stats['total_requests'] / elapsed
            print(f"Requests/sec: {req_per_sec:.3f}")
            
            # Estimate monthly usage
            monthly_estimate = req_per_sec * 86400 * 30
            print(f"Monthly estimate: {monthly_estimate:,.0f} requests")
            
            if monthly_estimate > 1000000:
                print("⚠️  WARNING: Exceeds WeatherAPI free tier (1M/month)")
        
        print("="*60 + "\n")
    
    def run(self):
        """Main producer loop"""
        logger.info("="*60)
        logger.info("🚀 STARTING WEATHER DATA PRODUCER")
        logger.info("="*60)
        logger.info(f"Cities: {len(self.cities)}")
        logger.info(f"Poll interval: {self.poll_interval} seconds")
        logger.info(f"Using: {'WeatherAPI.com REAL DATA' if not self.weather_api.use_mock else 'MOCK DATA'}")
        
        if not self.weather_api.use_mock and self.weather_api.api_key:
            logger.info(f"API Key: {self.weather_api.api_key[:12]}...")
            logger.info("ℹ️  Free tier: 1,000,000 requests/month (~1.4 requests/second)")
        logger.info("="*60)
        
        cycle_count = 0
        
        try:
            while True:
                cycle_start = time.time()
                cycle_count += 1
                
                logger.info(f"\n📡 CYCLE #{cycle_count} - {datetime.now().strftime('%H:%M:%S')}")
                
                self.produce_weather_data()
                
                # Print statistics every 5 cycles
                if cycle_count % 5 == 0:
                    self.print_statistics()
                
                # Calculate sleep time
                elapsed = time.time() - cycle_start
                sleep_time = max(5, self.poll_interval - elapsed)
                
                logger.info(f"Cycle completed in {elapsed:.2f}s. Sleeping for {sleep_time:.2f}s")
                time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            logger.info("\n" + "="*60)
            logger.info("🛑 SHUTTING DOWN PRODUCER")
            logger.info("="*60)
            self.print_statistics()
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info("Producer stopped cleanly")

if __name__ == "__main__":
    # Setup Kafka topics first
    setup_kafka_topics()
    
    # Start producer
    producer = WeatherDataProducer()
    producer.run()