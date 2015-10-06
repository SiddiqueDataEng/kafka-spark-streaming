"""
Kafka Event Producer
Simulates transaction events for testing
"""

from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class EventProducer:
    """Produce sample transaction events"""
    
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
    def generate_event(self):
        """Generate random transaction event"""
        event = {
            'event_id': f"evt_{int(time.time() * 1000)}",
            'user_id': f"user_{random.randint(1, 1000)}",
            'event_type': random.choice(['purchase', 'refund', 'login']),
            'timestamp': datetime.now().isoformat(),
            'amount': round(random.uniform(10, 1000), 2),
            'location': random.choice(['US', 'UK', 'CA', 'AU']),
            'device': random.choice(['mobile', 'desktop', 'tablet'])
        }
        return event
    
    def produce_events(self, topic='transactions', num_events=100, delay=0.1):
        """Produce events to Kafka topic"""
        logger.info(f"Producing {num_events} events to topic: {topic}")
        
        for i in range(num_events):
            event = self.generate_event()
            self.producer.send(topic, value=event)
            
            if (i + 1) % 10 == 0:
                logger.info(f"Produced {i + 1} events")
            
            time.sleep(delay)
        
        self.producer.flush()
        logger.info(f"Completed producing {num_events} events")
    
    def close(self):
        """Close producer"""
        self.producer.close()


if __name__ == "__main__":
    producer = EventProducer()
    try:
        producer.produce_events(num_events=1000, delay=0.1)
    finally:
        producer.close()
