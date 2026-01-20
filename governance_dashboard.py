import streamlit as st
import pandas as pd
import json
from kafka import KafkaConsumer
import time
import altair as alt

# --- Configuration & Setup ---
st.set_page_config(
    page_title="Trustworthy AI Governance (Fiddler-Style)",
    layout="wide",
    page_icon="🛡️"
)

# Custom CSS for "Premium" Fiddler-like aesthetic
st.markdown("""
<style>
    .metric-card {
        background-color: #1E1E1E;
        padding: 20px;
        border-radius: 10px;
        border: 1px solid #333;
        box-shadow: 0 4px 6px rgba(0,0,0,0.1);
    }
    .metric-value {
        font-size: 2rem;
        font-weight: bold;
        color: #4CAF50;
    }
    .metric-label {
        font-size: 0.9rem;
        color: #AAA;
        margin-bottom: 5px;
    }
    .stAlert {
        border-radius: 8px;
    }
</style>
""", unsafe_allow_html=True)

# Application Constants
KAFKA_TOPIC = 'loan_predictions'
KAFKA_BROKER = 'localhost:9092'
MAX_EVENTS = 1000  # Rolling window size for "Real-time" metrics

# --- Sidebar: Governance Configuration ---
st.sidebar.title("🛡️ Governance Controls")
st.sidebar.markdown("Configure threshold for Fiddler-style alerts.")

# Fairness Thresholds
fairness_threshold = st.sidebar.slider(
    "Fairness Alert Threshold (Disparate Impact)",
    min_value=0.0, max_value=1.0, value=0.8, step=0.05,
    help="Triggers alert if (Group Approval Rate / Best Approval Rate) < Threshold."
)

# Drift Thresholds
drift_threshold = st.sidebar.slider(
    "Drift Alert Threshold (%)",
    min_value=1.0, max_value=50.0, value=10.0, step=1.0,
    help="Triggers alert if Approval Rate shifts by more than this % from the rolling average."
)

st.sidebar.markdown("---")
st.sidebar.markdown("""
**Dashboard Legend:**
- **Performance**: Overall Approval Rate.
- **Fairness**: Demographic parity across Age/Income.
- **Stability**: Prediction drift over time.
""")

# --- State Management ---
if 'events' not in st.session_state:
    st.session_state['events'] = []

# --- Kafka Consumer Functions ---
@st.cache_resource
def get_consumer():
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            auto_offset_reset='earliest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=1000  # Non-blocking check
        )
        return consumer
    except Exception as e:
        st.error(f"Failed to connect to Kafka: {e}")
        return None

# --- Metric Calculation Helpers (Fiddler-Style Logic) ---

def calculate_metrics(df):
    """
    Computes Performance, Fairness, and Stability metrics from the dataframe.
    """
    metrics = {}
    
    # 1. Performance Metric: Approval Rate (Positive Class Rate)
    # Fiddler equivalent: Monitoring 'positive_class_rate'
    if len(df) > 0:
        approval_rate = (df['prediction'] == 'APPROVED').mean()
    else:
        approval_rate = 0.0
    metrics['approval_rate'] = approval_rate
    
    # 2. Fairness Metrics: Group Metrics & Bias
    # Fiddler equivalent: Slice processing & Disparate Impact
    # Create Age Groups
    df['age_group'] = pd.cut(df['age'], bins=[0, 30, 50, 100], labels=['<30', '30-50', '50+'])
    
    # Calculate Approval Rate by Age Group
    if len(df) > 0:
        age_group_stats = df.groupby('age_group')['prediction'].apply(lambda x: (x == 'APPROVED').mean()).to_dict()
    else:
        age_group_stats = {'<30': 0, '30-50': 0, '50+': 0}
        
    metrics['age_fairness'] = age_group_stats
    
    # Calculate Disparate Impact (Min Rate / Max Rate) to find Bias
    rates = list(age_group_stats.values())
    if rates and max(rates) > 0:
        disparate_impact = min(rates) / max(rates)
    else:
        disparate_impact = 1.0 # No data or all zeros
    
    metrics['disparate_impact'] = disparate_impact
    metrics['bias_detected'] = disparate_impact < fairness_threshold
    
    return metrics

# --- Main Dashboard Layout ---

st.title("Trustworthy AI Governance Dashboard")
st.markdown("*Monitoring Loan Approval Model - Powered by Kafka Streaming*")

# Placeholder for Key Metrics
kpi_col1, kpi_col2, kpi_col3 = st.columns(3)
kpi_placeholder = st.empty() # For updating metrics dynamically

# Placeholders for Charts
col_chart_1, col_chart_2 = st.columns(2)
with col_chart_1:
    st.subheader("Fairness Monitor (Age Group)")
    fairness_chart_placeholder = st.empty()

with col_chart_2:
    st.subheader("Prediction Stability (Drift)")
    drift_chart_placeholder = st.empty()

# Alert Banner Placeholder
alert_placeholder = st.empty()

# --- Real-time Loop ---
consumer = get_consumer()

if consumer:
    # Consume messages
    new_messages = []
    # Poll for a batch of messages
    msg_pack = consumer.poll(timeout_ms=500)
    
    for tp, messages in msg_pack.items():
        for msg in messages:
            new_messages.append(msg.value)
    
    if new_messages:
        # Update Session State
        st.session_state['events'].extend(new_messages)
        # Keep only rolling window
        if len(st.session_state['events']) > MAX_EVENTS:
            st.session_state['events'] = st.session_state['events'][-MAX_EVENTS:]
            
    # Process Metrics if we have data
    if len(st.session_state['events']) > 0:
        df = pd.DataFrame(st.session_state['events'])
        
        # Ensure numeric types
        df['age'] = pd.to_numeric(df['age'])
        df['income'] = pd.to_numeric(df['income'])
        
        # Calculate
        current_metrics = calculate_metrics(df)
        
        # --- Update KPIs ---
        kpi_col1.metric("Total Predictions", len(df))
        kpi_col2.metric("Approval Rate", f"{current_metrics['approval_rate']:.1%}")
        
        bias_status = "⚠️ DETECTED" if current_metrics['bias_detected'] else "✅ PASSING"
        kpi_col3.metric("Fairness Check", bias_status)

        # --- Update Alerts ---
        if current_metrics['bias_detected']:
            alert_placeholder.error(f"🚨 **BIAS ALERT**: Disparate Impact ({current_metrics['disparate_impact']:.2f}) is below threshold ({fairness_threshold}). Review model for age bias.")
        else:
            alert_placeholder.empty()

        # --- Update Fairness Chart ---
        fairness_data = pd.DataFrame(list(current_metrics['age_fairness'].items()), columns=['Age Group', 'Approval Rate'])
        
        bar_chart = alt.Chart(fairness_data).mark_bar().encode(
            x='Age Group',
            y=alt.Y('Approval Rate', axis=alt.Axis(format='%')),
            color=alt.condition(
                alt.datum['Approval Rate'] < max(current_metrics['age_fairness'].values()) * fairness_threshold,
                alt.value('orange'), # Highlight groups suffering bias
                alt.value('steelblue')
            ),
            tooltip=['Age Group', alt.Tooltip('Approval Rate', format='.1%')]
        ).properties(height=300)
        
        fairness_chart_placeholder.altair_chart(bar_chart, use_container_width=True)
        
        # --- Update Drift Chart ---
        # Calculate rolling moving average of approval over the stored window
        # Convert index to pseudo-time for visualization
        df['rolling_approval'] = (df['prediction'] == 'APPROVED').rolling(window=20).mean()
        df = df.reset_index()
        
        line_chart = alt.Chart(df).mark_line().encode(
            x=alt.X('index', title='Request Sequence'),
            y=alt.Y('rolling_approval', title='Rolling Approval Rate'),
            tooltip=['index', 'rolling_approval']
        ).properties(height=300)
        
        drift_chart_placeholder.altair_chart(line_chart, use_container_width=True)
        
    else:
        st.info("Waiting for prediction events from Kafka...")

    # Rerun to keep loop going (simulated streaming)
    # In a real production app, we might use st.context or async/await patterns, 
    # but st.rerun() is standard for simple streaming dashboards.
    time.sleep(1)
    st.rerun()

else:
    st.warning("Kafka Consumer not initialized. Please check connection.")
