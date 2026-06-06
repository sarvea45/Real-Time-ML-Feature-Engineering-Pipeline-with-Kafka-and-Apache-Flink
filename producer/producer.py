import os
import json
import time
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer

KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'kafka:9092')
USER_EVENTS_TOPIC = os.environ.get('USER_EVENTS_TOPIC', 'user-events')
CONTENT_METADATA_TOPIC = os.environ.get('CONTENT_METADATA_TOPIC', 'content-metadata')

USERS = ['user_binge_1', 'user_news_1', 'user_casual_1', 'user_test_1']
CONTENTS = [
    {'content_id': 'content_sci_fi_1', 'category': 'sci-fi'},
    {'content_id': 'content_action_1', 'category': 'action'},
    {'content_id': 'content_news_1', 'category': 'news'},
    {'content_id': 'content_comedy_1', 'category': 'comedy'}
]
EVENT_TYPES = ['view', 'view', 'view', 'like', 'share', 'click', 'click']

def wait_for_kafka():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda x: json.dumps(x).encode('utf-8'),
                key_serializer=lambda x: x.encode('utf-8') if x is not None else None
            )
            print("Successfully connected to Kafka.")
            return producer
        except Exception as e:
            print(f"Waiting for Kafka at {KAFKA_BROKER}... {e}")
            time.sleep(5)

def seed_metadata(producer):
    print("Seeding content metadata...")
    for c in CONTENTS:
        metadata = {
            "content_id": c['content_id'],
            "category": c['category'],
            "creator_id": "creator_" + str(random.randint(1, 10)),
            "publish_timestamp": datetime.utcnow().isoformat() + "Z"
        }
        producer.send(CONTENT_METADATA_TOPIC, key=c['content_id'], value=metadata)
    producer.flush()
    print("Metadata seeded.")

def generate_events(producer):
    # Accelerated time: 1 real second = 60 simulation seconds
    sim_time = datetime.utcnow()
    
    while True:
        sim_time += timedelta(seconds=60)
        
        # Generate a batch of events for this simulation minute
        num_events = random.randint(10, 30)
        
        for _ in range(num_events):
            user = random.choice(USERS)
            content = random.choice(CONTENTS)
            event_type = random.choice(EVENT_TYPES)
            dwell_time_ms = random.randint(1000, 120000)
            
            # 5% probability of being late by 35 to 90 seconds
            is_late = random.random() < 0.05
            if is_late:
                late_seconds = random.randint(35, 90)
                event_time = sim_time - timedelta(seconds=late_seconds)
            else:
                event_time = sim_time
                
            event = {
                "user_id": user,
                "content_id": content['content_id'],
                "event_type": event_type,
                "dwell_time_ms": dwell_time_ms,
                "timestamp": event_time.isoformat() + "Z"
            }
            
            producer.send(USER_EVENTS_TOPIC, value=event)
        
        producer.flush()
        print(f"Produced {num_events} events at simulation time {sim_time.isoformat()}Z")
        time.sleep(1) # 1 real second

if __name__ == "__main__":
    producer = wait_for_kafka()
    seed_metadata(producer)
    generate_events(producer)
