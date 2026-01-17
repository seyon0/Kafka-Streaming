import json
import logging
import os
import sys
import time
import pandas as pd
from datetime import datetime
from kafka import KafkaConsumer
from deltalake import write_deltalake
from dotenv import load_dotenv

# Setup paths using absolute path of the script
script_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(script_dir)
sys.path.append(project_root)

# Load env
load_dotenv(os.path.join(project_root, 'config', '.env'))

# Configuration
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC_RAW = os.getenv('TOPIC_RAW_WEATHER', 'raw-weather')
STORAGE_PATH = os.path.join(project_root, 'data', 'weather_delta_table')

# Ensure data directory exists
os.makedirs(STORAGE_PATH, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("storage-consumer")

class WeatherStorageConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            TOPIC_RAW,
            bootstrap_servers=KAFKA_BROKER,
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            # No group_id to act as independent consumer for now (or unique one)
        )
        self.buffer = []
        self.buffer_size = 10  # Write every 10 records (keep small for demo)
        self.last_write = time.time()
        self.write_interval = 30 # seconds

    def save_to_delta(self):
        if not self.buffer:
            return

        try:
            df = pd.DataFrame(self.buffer)
            
            # Ensure timestamp is datetime for partitioning/ordering
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            
            # Add partition columns
            df['date'] = df['timestamp'].dt.date
            df['hour'] = df['timestamp'].dt.hour

            # Write to Delta Table
            write_deltalake(
                STORAGE_PATH,
                df,
                mode='append',
                partition_by=['date'],
                schema_mode='merge' # Allow schema evolution
            )
            
            logger.info(f"💾 Saved {len(df)} records to Delta Table at {STORAGE_PATH}")
            self.buffer = []
            self.last_write = time.time()
            
        except Exception as e:
            logger.error(f"Failed to write to Delta Table: {e}")

    def run(self):
        logger.info(f"🚀 Storage Consumer started. Saving to: {STORAGE_PATH}")
        logger.info("Waiting for data...")

        try:
            for message in self.consumer:
                data = message.value
                self.buffer.append(data)

                # Check conditions to write
                if len(self.buffer) >= self.buffer_size or \
                   (time.time() - self.last_write > self.write_interval and self.buffer):
                    self.save_to_delta()

        except KeyboardInterrupt:
            logger.info("Stopping storage consumer...")
            self.save_to_delta() # Save remaining
        except Exception as e:
            logger.error(f"Error in storage loop: {e}")
        finally:
            self.consumer.close()

if __name__ == "__main__":
    consumer = WeatherStorageConsumer()
    consumer.run()
