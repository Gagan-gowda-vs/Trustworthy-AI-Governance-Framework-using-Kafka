import json
import time
import random
from kafka import KafkaProducer
from service.predict_loan import predict_loan

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


TOPIC_NAME = "loan_predictions"

def generate_loan_request(request_id):
    # Strategy: Force a mix of "Good" and "Risky" profiles to ensure ~50% approval for demo
    is_good_candidate = random.random() > 0.4  # 60% chance of a strong profile
    
    if is_good_candidate:
        # Strong Profile: High Score, Conservative Loan Amount
        credit_score = random.randint(720, 850)
        income = random.randint(60000, 150000)
        loan_amount = int(income * random.uniform(1.5, 3.0)) # Requesting 1.5x - 3x income
    else:
        # Risky Profile: Low Score, Aggressive Loan Amount
        credit_score = random.randint(300, 650)
        income = random.randint(20000, 80000)
        loan_amount = int(income * random.uniform(3.5, 6.0)) # Requesting 3.5x - 6x income

    return {
        "request_id": request_id,
        "age": random.randint(21, 65),
        "income": income,
        "loan_amount": loan_amount,
        "credit_score": credit_score
    }

print("Streaming loan predictions...\n")

counter = 1
while True:
    loan_request = generate_loan_request(f"REQ{counter:06d}")
    prediction = predict_loan(loan_request)

    prediction["age"] = loan_request["age"]
    prediction["income"] = loan_request["income"]

    producer.send(TOPIC_NAME, prediction)

    producer.flush()

    print("Sent:", prediction)

    counter += 1
    time.sleep(2)   # ⏱ every 2 seconds
