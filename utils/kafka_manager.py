from kafka import KafkaAdminClient
from kafka.admin import NewTopic
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def setup_kafka_topics():
    """Create required Kafka topics"""
    try:
        admin = KafkaAdminClient(bootstrap_servers='localhost:9092')
        
        topics = [
            NewTopic(name="raw-weather", num_partitions=3, replication_factor=1),
            NewTopic(name="weather-alerts", num_partitions=2, replication_factor=1),
            NewTopic(name="weather-analytics", num_partitions=3, replication_factor=1)
        ]
        
        admin.create_topics(topics)
        logger.info("Created Kafka topics")
        admin.close()
        
    except Exception as e:
        logger.info(f"Topics already exist or error: {e}")