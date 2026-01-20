import json
from kafka import KafkaConsumer

print("🔥 GOVERNANCE CONSUMER FILE LOADED 🔥")

TOPIC_NAME = "loan_predictions"

def safe_json_deserializer(v):
    try:
        return json.loads(v.decode("utf-8"))
    except Exception:
        return None

# ❌ NO group_id here (IMPORTANT)
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=safe_json_deserializer
)

age_groups = {
    "Young": {"total": 0, "approved": 0},
    "Middle": {"total": 0, "approved": 0},
    "Senior": {"total": 0, "approved": 0}
}

income_groups = {
    "Low": {"total": 0, "approved": 0},
    "Medium": {"total": 0, "approved": 0},
    "High": {"total": 0, "approved": 0}
}

def get_age_group(age):
    if age < 30:
        return "Young"
    elif age <= 50:
        return "Middle"
    else:
        return "Senior"

def get_income_group(income):
    if income < 40000:
        return "Low"
    elif income <= 80000:
        return "Medium"
    else:
        return "High"

print("Starting governance monitoring...\n")

for message in consumer:
    event = message.value

    if event is None or not all(k in event for k in ("age", "income", "prediction")):
        continue

    age_group = get_age_group(event["age"])
    income_group = get_income_group(event["income"])

    age_groups[age_group]["total"] += 1
    income_groups[income_group]["total"] += 1

    if event["prediction"] == "APPROVED":
        age_groups[age_group]["approved"] += 1
        income_groups[income_group]["approved"] += 1

    print("----- GOVERNANCE METRICS -----")

    print("\nApproval Rate by Age Group:")
    for group, stats in age_groups.items():
        if stats["total"] > 0:
            rate = (stats["approved"] / stats["total"]) * 100
            print(f"{group}: {rate:.2f}%")
            if group == "Senior" and rate < 15:
                print("🚨 BIAS ALERT: Senior approval rate too low!")

    print("\nApproval Rate by Income Group:")
    for group, stats in income_groups.items():
        if stats["total"] > 0:
            rate = (stats["approved"] / stats["total"]) * 100
            print(f"{group}: {rate:.2f}%")

    print("\n-----------------------------\n")
