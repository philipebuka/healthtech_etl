import json
import os
from datetime import datetime, timezone

from kafka import KafkaConsumer
from minio import Minio
from dotenv import load_dotenv

load_dotenv()

# Connect to MinIO
minio_client = Minio(
    os.getenv("MINIO_ENDPOINT"),
    access_key=os.getenv("MINIO_ACCESS_KEY"),
    secret_key=os.getenv("MINIO_SECRET_KEY"),
    secure=False
)

bucket = os.getenv("MINIO_BUCKET")

# Create bucket if it doesn't exist
if not minio_client.bucket_exists(bucket):
    minio_client.make_bucket(bucket)

# Connect to Kafka
consumer = KafkaConsumer(
    "healthcare.public.patients",
    bootstrap_servers="localhost:9092",
    group_id="healthcare-minio-consumer",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("Listening for patient events...")

for message in consumer:
    event = message.value

    timestamp = datetime.now(timezone.utc)
    filename = (
        f"raw/patients/year={timestamp:%Y}/"
        f"month={timestamp:%m}/day={timestamp:%d}/"
        f"event_{message.partition}_{message.offset}.json"
    )

    data = json.dumps(event).encode("utf-8")

    minio_client.put_object(
        bucket,
        filename,
        data=__import__("io").BytesIO(data),
        length=len(data),
        content_type="application/json"
    )

    consumer.commit()
    print(f"Uploaded: {filename}")