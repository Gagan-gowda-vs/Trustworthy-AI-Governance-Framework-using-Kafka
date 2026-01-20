# import json
# from kafka import KafkaProducer
# # from service.predict_loan import predict_loan
# from service.predict_loan import predict_loan


# # Create Kafka producer
# producer = KafkaProducer(
#     bootstrap_servers="localhost:9092",
#     value_serializer=lambda v: json.dumps(v).encode("utf-8")
# )

# TOPIC_NAME = "loan_predictions"

# # Sample loan request
# loan_request = {
#     "request_id": "REQ123",
#     "age": 35,
#     "income": 50000,
#     "loan_amount": 200000,
#     "credit_score": 720
# }

# # Get prediction
# prediction_result = predict_loan(loan_request)

# # Send to Kafka
# producer.send(TOPIC_NAME, prediction_result)
# producer.flush()

# print("Sent to Kafka:", prediction_result)




import json
from kafka import KafkaProducer
from service.predict_loan import predict_loan

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC_NAME = "loan_predictions"

# Sample loan request
loan_request = {
    "request_id": "REQ123",
    "age": 35,
    "income": 50000,
    "loan_amount": 200000,
    "credit_score": 720
}

# Get prediction from ML service
prediction_result = predict_loan(loan_request)

# Send to Kafka
producer.send(TOPIC_NAME, prediction_result)
producer.flush()

print("Sent to Kafka:", prediction_result)
