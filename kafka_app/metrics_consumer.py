import json
from kafka import KafkaConsumer

TOPIC_NAME = "loan_predictions"

def safe_json_deserializer(v):
    try:
        return json.loads(v.decode("utf-8"))
    except Exception:
        return None

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=safe_json_deserializer
)

total_events = 0
approved_count = 0
rejected_count = 0

print("Starting stream metrics consumer...\n")

for message in consumer:
    event = message.value

    if event is None or "prediction" not in event:
        print("Skipping invalid event:", event)
        continue

    total_events += 1

    if event["prediction"] == "APPROVED":
        approved_count += 1
    else:
        rejected_count += 1

    approval_rate = (approved_count / total_events) * 100

    print("----- STREAM METRICS -----")
    print(f"Total events   : {total_events}")
    print(f"Approved       : {approved_count}")
    print(f"Rejected       : {rejected_count}")
    print(f"Approval Rate  : {approval_rate:.2f}%\n")
