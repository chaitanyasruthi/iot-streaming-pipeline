import os
import json
import time
import random
import logging
from datetime import datetime, timezone
from google.cloud import pubsub_v1
from tenacity import retry, wait_exponential, stop_after_attempt

logging.basicConfig(level=logging.INFO)

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID = os.getenv("PUBSUB_TOPIC_RAW")

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)


def generate_sensor_data(device_id: str) -> dict:
    return {
        "device_id": device_id,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "temperature_celsius": round(random.uniform(-20, 60), 2),
        "humidity_percent": round(random.uniform(10, 90), 2)
    }


@retry(wait=wait_exponential(multiplier=1, min=1, max=10),
       stop=stop_after_attempt(5))
def publish_message(data: dict):
    message = json.dumps(data).encode("utf-8")
    future = publisher.publish(topic_path, message)
    logging.info(f"Published: {data}")
    return future.result()


if __name__ == "__main__":
    while True:
        data = generate_sensor_data("device-001")
        try:
            publish_message(data)
        except Exception as e:
            logging.error(f"Publishing failed: {e}")
        time.sleep(1)
