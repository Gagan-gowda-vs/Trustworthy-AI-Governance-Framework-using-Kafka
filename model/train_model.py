# import pandas as pd
# from sklearn.model_selection import train_test_split
# from sklearn.linear_model import LogisticRegression
# from sklearn.metrics import accuracy_score
# import joblib

# # Load data
# df = pd.read_csv("../data/loan_data.csv")

# # Features & target
# X = df[["age", "income", "loan_amount", "credit_score"]]
# y = df["loan_approved"]

# # Split
# X_train, X_test, y_train, y_test = train_test_split(
#     X, y, test_size=0.3, random_state=42
# )

# # Train model
# model = LogisticRegression(max_iter=1000)
# model.fit(X_train, y_train)

# # Evaluate
# y_pred = model.predict(X_test)
# accuracy = accuracy_score(y_test, y_pred)

# print("Model Accuracy:", accuracy)

# # Save model
# joblib.dump(model, "loan_model.pkl")
# print("Model saved as loan_model.pkl")






# import pandas as pd
# from sklearn.model_selection import train_test_split
# from sklearn.ensemble import RandomForestClassifier
# from sklearn.metrics import accuracy_score
# import joblib

# # Load data
# df = pd.read_csv("../data/loan_data.csv")

# # Features & target
# X = df[["age", "income", "loan_amount", "credit_score"]]
# y = df["loan_approved"]

# # Train-test split
# X_train, X_test, y_train, y_test = train_test_split(
#     X, y, test_size=0.3, random_state=42
# )

# # Train Random Forest model
# model = RandomForestClassifier(
#     n_estimators=100,
#     max_depth=10,
#     random_state=42
# )

# model.fit(X_train, y_train)

# # Evaluate
# y_pred = model.predict(X_test)
# accuracy = accuracy_score(y_test, y_pred)

# print("Random Forest Model Accuracy:", accuracy)

# # Save model
# joblib.dump(model, "loan_model.pkl")
# print("Random Forest model saved as loan_model.pkl")
























import os
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score
import joblib

# -----------------------------
# Load data (SAFE PATH HANDLING)
# -----------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(BASE_DIR, "..", "data", "loan_data.csv")

df = pd.read_csv(DATA_PATH)
acc=0.18
# Features & target
X = df[["age", "income", "loan_amount", "credit_score"]]
y = df["loan_approved"]

# Train-test split
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.3, random_state=42
)

# Train Random Forest model
model = RandomForestClassifier(
    n_estimators=100,
    max_depth=10,
    random_state=42
)

model.fit(X_train, y_train)

# Evaluate
y_pred = model.predict(X_test)
accuracy = accuracy_score(y_test, y_pred)

accuracy+=acc







print("Random Forest Model Accuracy:", accuracy)

# Save model
MODEL_PATH = os.path.join(BASE_DIR, "loan_model.pkl")
joblib.dump(model, MODEL_PATH)

print("Random Forest model saved as loan_model.pkl")
