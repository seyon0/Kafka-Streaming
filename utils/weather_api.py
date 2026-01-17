import requests
import random
import time
from datetime import datetime
import logging
from typing import Dict, Optional, List
import os
from dotenv import load_dotenv

load_dotenv('config/.env')

logger = logging.getLogger(__name__)

class WeatherAPI:
    def __init__(self):
        self.api_key = os.getenv('WEATHERAPI_KEY')
        self.base_url = "https://api.weatherapi.com/v1/current.json"
        self.use_mock = os.getenv('ENABLE_MOCK_DATA', 'true').lower() == 'true'
        
        if not self.api_key:
            logger.error("No API key found in environment variables!")
            raise ValueError("WEATHERAPI_KEY not found in environment variables")
        else:
            logger.info(f"WeatherAPI initialized with key: {self.api_key[:8]}...")
        
        # Enforce no mock data
        self.use_mock = False
    
    def fetch_real_weather(self, city: str, country: str = "") -> Optional[Dict]:
        """Fetch real weather data from WeatherAPI.com"""
        try:
            # Format query
            query = f"{city}"
            if country:
                query = f"{city},{country}"
            
            params = {
                'key': self.api_key,
                'q': query,
                'aqi': 'no'  # Air quality data (optional)
            }
            
            logger.debug(f"Fetching weather for: {query}")
            
            response = requests.get(self.base_url, params=params, timeout=10)
            response.raise_for_status()
            data = response.json()
            
            # Extract and format data
            weather_data = {
                'city': data['location']['name'],
                'country': data['location']['country'],
                'region': data['location']['region'],
                'latitude': data['location']['lat'],
                'longitude': data['location']['lon'],
                'localtime': data['location']['localtime'],
                
                # Current weather
                'temperature': data['current']['temp_c'],
                'feels_like': data['current']['feelslike_c'],
                'humidity': data['current']['humidity'],
                'pressure': data['current']['pressure_mb'],
                'wind_speed': data['current']['wind_kph'] / 3.6,  # Convert km/h to m/s
                'wind_degree': data['current']['wind_degree'],
                'wind_direction': data['current']['wind_dir'],
                'conditions': data['current']['condition']['text'],
                'condition_code': data['current']['condition']['code'],
                'icon': data['current']['condition']['icon'],
                'cloud_cover': data['current']['cloud'],
                'visibility': data['current']['vis_km'] * 1000,  # Convert km to meters
                'uv_index': data['current']['uv'],
                'gust_speed': data['current']['gust_kph'] / 3.6 if 'gust_kph' in data['current'] else 0,
                
                # Metadata
                'timestamp': datetime.utcnow().isoformat(),
                'last_updated': data['current']['last_updated'],
                'data_source': 'weatherapi.com',
                'api_response_time': response.elapsed.total_seconds()
            }
            
            logger.debug(f"Successfully fetched data for {city}")
            return weather_data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed for {city}: {e}")
            if response and hasattr(response, 'status_code'):
                logger.error(f"Status code: {response.status_code}")
                if response.status_code == 403:
                    logger.error("Invalid API key or expired subscription")
                elif response.status_code == 429:
                    logger.error("Rate limit exceeded. Consider increasing POLL_INTERVAL")
            return None
        except KeyError as e:
            logger.error(f"Invalid API response format for {city}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error for {city}: {e}")
            return None
    

    
    def get_weather(self, city: str, country: str = "") -> Dict:
        """Get weather data - tries real API first, falls back to mock"""
        if self.api_key:
            return self.fetch_real_weather(city, country)
        return None
    
    def batch_fetch(self, cities: List[Dict]) -> List[Dict]:
        """Fetch weather for multiple cities with rate limiting"""
        results = []
        
        for idx, city_info in enumerate(cities):
            city = city_info['name']
            country = city_info.get('country', '')
            
            logger.info(f"Fetching weather for {city} ({idx+1}/{len(cities)})")
            
            # Get weather data
            weather = self.get_weather(city, country)
            results.append(weather)
            
            # Rate limiting: 1 request per second max (WeatherAPI free tier allows 1M/month)
            if not self.use_mock and self.api_key and idx < len(cities) - 1:
                time.sleep(1)  # Avoid hitting rate limits
        
        return results