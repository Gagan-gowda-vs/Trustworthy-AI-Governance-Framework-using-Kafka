import streamlit as st
import json
from kafka import KafkaConsumer
import pandas as pd
import time

# -----------------------------
# Page Config
# -----------------------------
st.set_page_config(
    page_title="Trustworthy AI Governance Dashboard",
    layout="wide"
)

st.title("📊 Trustworthy AI Governance Dashboard")
st.markdown("""
**Real-time monitoring of Loan Approval AI decisions**  
Kafka Topic: `loan_predictions`
""")

# -----------------------------
# Kafka Consumer
# -----------------------------
consumer = KafkaConsumer(
    "loan_predictions",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

# -----------------------------
# State Variables
# -----------------------------
total_events = 0
approved = 0
rejected = 0

age_groups = {"Young": [0, 0], "Middle": [0, 0], "Senior": [0, 0]}
income_groups = {"Low": [0, 0], "Medium": [0, 0], "High": [0, 0]}

approval_trend = []

# -----------------------------
# Helpers
# -----------------------------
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

# -----------------------------
# Placeholders
# -----------------------------
kpi = st.empty()
charts = st.empty()
alerts = st.empty()

# -----------------------------
# Streaming Loop
# -----------------------------
for message in consumer:
    event = message.value

    if not isinstance(event, dict) or "prediction" not in event:
        continue

    total_events += 1

    if event["prediction"] == "APPROVED":
        approved += 1
    else:
        rejected += 1

    approval_rate = (approved / total_events) * 100
    approval_trend.append(approval_rate)

    # Age
    age = get_age_group(event["age"])
    age_groups[age][0] += 1
    if event["prediction"] == "APPROVED":
        age_groups[age][1] += 1

    # Income
    income = get_income_group(event["income"])
    income_groups[income][0] += 1
    if event["prediction"] == "APPROVED":
        income_groups[income][1] += 1

    # -----------------------------
    # KPIs
    # -----------------------------
    with kpi.container():
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Total Events", total_events)
        c2.metric("Approved", approved)
        c3.metric("Rejected", rejected)
        c4.metric("Approval Rate", f"{approval_rate:.2f}%")

    # -----------------------------
    # Charts
    # -----------------------------
    with charts.container():
        col1, col2, col3 = st.columns(3)

        # Age Chart
        age_df = pd.DataFrame({
            "Approval Rate (%)": {
                k: (v[1] / v[0]) * 100 if v[0] else 0
                for k, v in age_groups.items()
            }
        })

        col1.subheader("👥 Approval by Age Group")
        col1.bar_chart(age_df)

        # Income Chart
        income_df = pd.DataFrame({
            "Approval Rate (%)": {
                k: (v[1] / v[0]) * 100 if v[0] else 0
                for k, v in income_groups.items()
            }
        })

        col2.subheader("💰 Approval by Income Group")
        col2.bar_chart(income_df)

        # Trend Chart
        trend_df = pd.DataFrame(
            approval_trend,
            columns=["Approval Rate (%)"]
        )

        col3.subheader("📈 Approval Rate Trend")
        col3.line_chart(trend_df)

    # -----------------------------
    # Alerts
    # -----------------------------
    with alerts.container():
        st.subheader("🚨 Governance Alerts")

        if age_groups["Senior"][0] > 0:
            senior_rate = (age_groups["Senior"][1] / age_groups["Senior"][0]) * 100
            if senior_rate < 15:
                st.error("Bias Alert: Senior approval rate is too low!")

        if income_groups["Low"][0] > 0:
            low_rate = (income_groups["Low"][1] / income_groups["Low"][0]) * 100
            if low_rate < 5:
                st.warning("Fairness Warning: Low-income approval rate is very low")

    time.sleep(1)
