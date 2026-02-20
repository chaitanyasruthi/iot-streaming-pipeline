🚀 Real-Time IoT Streaming Data Pipeline
📌 Project Overview

This project implements a real-time streaming data pipeline that simulates IoT sensor readings, performs validation and transformation, and stores clean data in a relational database for immediate analysis.

The system follows an event-driven microservices architecture using:

Python

Google Cloud Pub/Sub (Emulator)

MySQL

Docker & Docker Compose

The pipeline ensures robust data quality validation, reliable message processing, and batch database insertion for efficiency.

🏗 Architecture
Producer  →  Pub/Sub Topic  →  Consumer  →  MySQL Database

Components

Producer Service

Simulates IoT sensor data

Publishes JSON messages to Pub/Sub

Implements retry with exponential backoff

Pub/Sub (Emulator)

Acts as a message broker

Decouples producer and consumer

Consumer Service

Subscribes to topic

Parses & validates messages

Applies data quality checks

Batch inserts into MySQL

Uses ACK/NACK for reliability

MySQL Database

Stores validated sensor data

Supports real-time analytics

📊 Data Schema

Each message contains:

{
  "device_id": "device-001",
  "timestamp_utc": "2026-02-20T08:41:24.566852+00:00",
  "temperature_celsius": 25.4,
  "humidity_percent": 60.2
}

🗄 MySQL Table Schema
CREATE TABLE IF NOT EXISTS sensor_readings (
    id INT AUTO_INCREMENT PRIMARY KEY,
    device_id VARCHAR(255) NOT NULL,
    timestamp_utc DATETIME NOT NULL,
    temperature_celsius FLOAT NOT NULL,
    humidity_percent FLOAT NOT NULL,
    processing_timestamp_utc DATETIME NOT NULL
);

✅ Data Quality Rules Implemented

The consumer validates:

1️⃣ Required Fields

device_id

timestamp_utc

temperature_celsius

humidity_percent

2️⃣ Data Type Validation

temperature → float

humidity → float

timestamp → valid ISO 8601

3️⃣ Range Checks

Temperature: -50 to 100 °C

Humidity: 0 to 100 %

4️⃣ Timestamp Validation

Must be valid ISO format

Converted to Python datetime

Invalid messages are logged and not inserted.

🔁 Error Handling Strategy
Producer

Retry logic with exponential backoff

Logs publishing failures

Consumer

JSON parsing validation

Schema validation

Range validation

Batch insertion

Proper ACK/NACK handling

Logs validation and DB errors

📦 Containerization

The entire system runs locally using Docker Compose:

MySQL container

Pub/Sub emulator container

Producer container

Consumer container

This ensures reproducibility across environments.

🛠 Setup Instructions
1️⃣ Clone Repository
git clone <your_repo_url>
cd iot-pipeline

2️⃣ Start Services
docker-compose up --build


To run in background:

docker-compose up -d

🔎 How to Verify
Check Running Containers
docker ps


You should see:

mysql

pubsub-emulator

producer

consumer

Check Logs
docker-compose logs -f


You should see:

Published: {...}
Received: {...}
Inserted X records into MySQL

Verify Data in MySQL
docker exec -it iot-pipeline-mysql-1 mysql -uroot -p


Password:

root


Then:

USE iot_data;
SELECT COUNT(*) FROM sensor_readings;


Row count should increase continuously.

📸 Screenshots


Docker containers running

Logs showing insert

MySQL row count

Sample data

🧠 Key Concepts Demonstrated

Event-driven architecture

Pub/Sub messaging

Streaming data ingestion

Schema validation

Range-based data quality checks

Batch database insertion

Idempotency considerations

Docker-based microservices

Local cloud emulator usage

🚀 Future Improvements

Add Dead Letter Queue (DLQ)

Add automated topic creation

Add unit tests

Add Prometheus metrics

Deploy to real GCP Pub/Sub

Implement CI/CD pipeline

🎯 Conclusion

This project demonstrates the ability to build a scalable, reliable, and production-ready real-time streaming data pipeline with robust data validation and error handling.

It reflects practical data engineering skills required for modern IoT and streaming architectures.