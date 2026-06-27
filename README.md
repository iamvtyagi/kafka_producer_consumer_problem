# Kafka Producer & Consumer Throughput Monitoring System

## Overview
A real-time message streaming system using Apache Kafka and Python. It simulates high-throughput messaging, calculates message throughput in real time, and logs these metrics to a CSV file.

## Prerequisites
- Docker & Docker Compose
- Python 3.8+

## Setup Instructions

1. **Start Kafka Cluster**
Ensure Kafka is running. The included `docker-compose.yml` can be used to spin up a local Kafka cluster.
```bash
docker compose up -d
```

2. **Create a Virtual Environment & Install Dependencies**
```bash
python -m venv venv
# On Windows:
venv\Scripts\activate
# On Linux/macOS:
# source venv/bin/activate

pip install -r requirements.txt
```

3. **Initialize the Topic**
Run `config.py` to create the `throughput-test` topic if it doesn't already exist.
```bash
python config.py
```

## Running the Application

Open two terminal windows (ensure the virtual environment is activated in both).

**Terminal 1 (Consumer)**
Run the consumer first to ensure it's ready to receive metrics:
```bash
python consumer.py
```

**Terminal 2 (Producer)**
Run the producer to start publishing messages:
```bash
python producer.py
```

## Logs and Metrics
The consumer calculates the throughput metrics every second and prints them to the terminal. It also saves these statistics to `throughput_logs.csv` in the root directory for future analysis.
