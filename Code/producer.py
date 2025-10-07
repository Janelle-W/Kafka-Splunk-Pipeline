# producer.py
"""
Producer Script

Purpose:
    This script streams Sysmon logs from a CSV file to a Kafka topic.

Requirements:
    - kafka-python
    - csv
    - json
    - time

Usage:
    Update the CSV file path and Kafka topic name placeholders before running.
"""

# === Imports ===
from kafka import KafkaProducer
import csv
import json
import time
 

# === Kafka Setup ===
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
 
# === Configuration ===
# Update this with your actual CSV file location
csv_file_path = '<INSERT_PATH_TO_CSV>' # Example: 'data/evtx_data.csv'
 
# Define the Kafka topic to send data to
topic = '<INSERT_TOPIC_NAME>' # Example: 'sysmon-logs'
 
# === Stream the CSV data to Kafka ===
with open(csv_file_path, 'r') as csvfile:
    reader = csv.DictReader(csvfile)
    for row in reader:
        if row.get("ProcessGuid"):  # Optional filter
            producer.send(topic, row)
            print(f"Sent: {row['ProcessGuid']}")
            time.sleep(0.5) 

# === Cleanup ===            
producer.flush()
producer.close()
