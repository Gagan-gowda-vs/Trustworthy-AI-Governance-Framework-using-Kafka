import json
from kafka import KafkaConsumer

TOPIC_NAME = "loan_predictions"

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers="host.docker.internal:29092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("Listening for loan predictions...\n")

for message in consumer:
    print("Received from Kafka:", message.value)
