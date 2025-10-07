# splunk_key_consumer.py
"""
Consumer Script

Purpose:
    This script consumes Sysmon logs from a Kafka topic and forwards filtered events to Splunk using the HTTP Event Collector (HEC) endpoint.

Requirements:
    - kafka-python
    - requests
    - json

Usage:
    Update the Kafka topic name and Splunk HEC URL/token placeholders before running.
"""

# === Imports ===
from kafka import KafkaConsumer
import json
import requests

# === Configuration ===
# Update these with Splunk HEC configuration
SPLUNK_HEC_URL = "<INSERT_SPLUNK_HEC_URL>"  # Example: 'https://splunk.example.com:8088/services/collector/event'
SPLUNK_TOKEN = "<INSERT_SPLUNK_TOKEN>"  

headers = {
    'Authorization': f'Splunk {SPLUNK_TOKEN}'
}

# === Kafka Setup ===
consumer = KafkaConsumer(
    '<INSERT_TOPIC_NAME>', # Example: 'sysmon-key-features'
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='splunk-filtered',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# === Forward Events to Splunk ===
print("[*] Forwarding filtered logs to Splunk...\n")
 
for message in consumer:
    event_data = {
        "event": message.value
    }
 
    try:
        response = requests.post(SPLUNK_HEC_URL, headers=headers, json=event_data, verify=False, timeout=5)
        if response.status_code == 200:
            print(f"[✓] Sent filtered event to Splunk: {message.value}")
        else:
            print(f"[X] Failed to send: {response.status_code} — {response.text}")
    except Exception as e:
        print(f"[!] Error: {e}")