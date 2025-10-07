# Kafka-Splunk Pipeline

A data pipeline for streaming and processing logs from Kafka to Splunk in real-time.

## Features

- **Kafka-Splunk Integration**: Stream Sysmon logs from Kafka to Splunk HEC
- **Real-time Processing**: Transform and filter log data on-the-fly
- **Modular Design**: Easy to extend with additional connectors

## Project Structure

```
Kafka-Splunk-Pipeline/
├── Code/
│   ├── producer.py          # Streams CSV data to Kafka
│   ├── transform.py         # Filters and transforms log data
│   └── splunk_key_consumer.py  # Forwards data to Splunk HEC
├── sample_data/
│   └── sample_sysmon_logs.csv  # Example Sysmon log data for testing
├── requirements.txt
└── README.md
```

## Setup

### Prerequisites
- Python 3.7+
- Apache Kafka running on localhost:9092
- Splunk instance with HTTP Event Collector (HEC) enabled

### Installation

1. **Clone the repository**
   ```bash
   git clone <your-repo-url>
   cd Kafka-Splunk-Pipeline
   ```

2. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure environment**
   ```bash
   # Edit the scripts directly with your actual values
   # See Configuration section below for details
   # For testing, you can use the provided sample data:
   # csv_file_path = 'sample_data/sample_sysmon_logs.csv'
   ```

## Usage

### 1. Start the Producer
```bash
python Code/producer.py
```

### 2. Run the Transform (optional)
```bash
python Code/transform.py
```

### 3. Start the Splunk Consumer
```bash
python Code/splunk_key_consumer.py
```

## Configuration

### Expected CSV Format

The pipeline expects Sysmon log data in CSV format with the following key columns:
- `ProcessGuid`: Unique process identifier (required for filtering)
- `EventTime`: Timestamp of the event
- `ProcessId`: Process ID
- `Image`: Executable path
- `CommandLine`: Command line arguments
- `User`: User context
- Additional Sysmon fields as needed

A sample CSV file is provided in `sample_data/sample_sysmon_logs.csv` for testing.

### Script Configuration

Update the placeholder values in each script or use environment variables:

- `<INSERT_PATH_TO_CSV>`: Path to your Sysmon CSV file
- `<INSERT_TOPIC_NAME>`: Kafka topic name
- `<INSERT_SPLUNK_HEC_URL>`: Your Splunk HEC endpoint
- `<INSERT_SPLUNK_TOKEN>`: Your Splunk HEC token

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
