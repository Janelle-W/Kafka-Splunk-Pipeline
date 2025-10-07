# transform.py
"""
Transform Script

Purpose:
    This script transforms Sysmon logs by filtering relevant fields and sending them to a Kafka topic.

Requirements:
    - kafka-python
    - json

Usage:
    Update the Kafka topic name and ensure the Sysmon logs are being consumed from the correct topic.
"""

# === Imports ===
from kafka import KafkaConsumer, KafkaProducer
import json
 
# === Kafka Setup ===
consumer = KafkaConsumer(
    '<INSERT_SOURCE_TOPIC_NAME>', # Example: 'sysmon-logs'
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='transformer',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# === Transform and Forward Events ===
for message in consumer:
    raw_event = message.value
 
    filtered_event = {
        'EventID': raw_event.get('EventID'),
        'ProcessGuid': raw_event.get('ProcessGuid'),
        'Image': raw_event.get('Image'),
        'CommandLine': raw_event.get('CommandLine')
    }
 
    producer.send('<INSERT_DESTINATION_TOPIC_NAME>', filtered_event)
    print(f"[+] Forwarded filtered event: {filtered_event}")