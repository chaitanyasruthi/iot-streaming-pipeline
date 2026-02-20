import os
import json
import logging
from datetime import datetime
from google.cloud import pubsub_v1
import mysql.connector
os.environ["PUBSUB_EMULATOR_HOST"] = os.getenv("PUBSUB_EMULATOR_HOST")

logging.basicConfig(level=logging.INFO)

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID = os.getenv("PUBSUB_TOPIC_RAW")
SUBSCRIPTION_ID = "iot-sub"

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")

BATCH_SIZE = 5
buffer = []


def get_db_connection():
    return mysql.connector.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE
    )


def validate_data(data):
    required_fields = [
        "device_id",
        "timestamp_utc",
        "temperature_celsius",
        "humidity_percent"
    ]

    for field in required_fields:
        if field not in data or data[field] in (None, ""):
            raise ValueError(f"Missing required field: {field}")

    temperature = float(data["temperature_celsius"])
    humidity = float(data["humidity_percent"])

    if not (-50 <= temperature <= 100):
        raise ValueError("Temperature out of range")

    if not (0 <= humidity <= 100):
        raise ValueError("Humidity out of range")

    timestamp = datetime.fromisoformat(data["timestamp_utc"])

    return (
        data["device_id"],
        timestamp,
        temperature,
        humidity,
        datetime.utcnow()
    )


def insert_batch(records):
    conn = get_db_connection()
    cursor = conn.cursor()

    sql = """
        INSERT INTO sensor_readings
        (device_id, timestamp_utc, temperature_celsius,
         humidity_percent, processing_timestamp_utc)
        VALUES (%s, %s, %s, %s, %s)
    """

    cursor.executemany(sql, records)
    conn.commit()

    cursor.close()
    conn.close()

    logging.info(f"Inserted {len(records)} records into MySQL")


def callback(message):
    global buffer

    try:
        data = json.loads(message.data.decode())
        logging.info(f"Received: {data}")

        validated = validate_data(data)
        buffer.append(validated)

        if len(buffer) >= BATCH_SIZE:
            insert_batch(buffer)
            buffer.clear()

        message.ack()

    except Exception as e:
        logging.error(f"Error processing message: {e}")
        message.ack()  # Prevent infinite retry loop


def create_subscription():
    subscriber = pubsub_v1.SubscriberClient()
    topic_path = subscriber.topic_path(PROJECT_ID, TOPIC_ID)
    subscription_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)

    try:
        subscriber.create_subscription(
            name=subscription_path,
            topic=topic_path
        )
        logging.info("Subscription created.")
    except Exception:
        logging.info("Subscription already exists.")

    return subscriber, subscription_path


if __name__ == "__main__":
    subscriber, subscription_path = create_subscription()

    streaming_pull_future = subscriber.subscribe(
        subscription_path,
        callback=callback
    )

    logging.info("Listening for messages...")

    try:
        streaming_pull_future.result()
    except KeyboardInterrupt:
        streaming_pull_future.cancel()
