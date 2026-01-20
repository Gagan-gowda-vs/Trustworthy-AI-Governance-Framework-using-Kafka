import os
import joblib
import pandas as pd

# -------------------------------
# Load trained model (SAFE PATH)
# -------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MODEL_PATH = os.path.join(BASE_DIR, "..", "model", "loan_model.pkl")

model = joblib.load(MODEL_PATH)

# -------------------------------
# Prediction function
# -------------------------------
def predict_loan(data):
    features = pd.DataFrame([{
        "age": data["age"],
        "income": data["income"],
        "loan_amount": data["loan_amount"],
        "credit_score": data["credit_score"]
    }])

    prob = model.predict_proba(features)[0][1]
    prediction = "APPROVED" if prob >= 0.5 else "REJECTED"

    return {
        "request_id": data["request_id"],
        "prediction": prediction,
        "confidence": round(float(prob), 2)
    }

# -------------------------------
# Local test
# -------------------------------
if __name__ == "__main__":
    sample_request = {
        "request_id": "REQ123",
        "age": 35,
        "income": 50000,
        "loan_amount": 200000,
        "credit_score": 720
    }

    result = predict_loan(sample_request)
    print(result)
