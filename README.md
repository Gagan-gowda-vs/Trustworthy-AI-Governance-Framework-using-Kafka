
# 📊 Trustworthy AI Governance Dashboard

A real-time stream processing application for monitoring and analyzing loan approval AI decisions using Apache Kafka and Streamlit. This project demonstrates how to build a trustworthy AI system with governance, real-time monitoring, and bias detection capabilities.

## 🎯 Project Overview

This project implements a **real-time loan approval prediction system** with comprehensive governance monitoring. It uses:
- **Apache Kafka** for stream processing
- **Machine Learning** for loan predictions (Logistic Regression)
- **Streamlit** for interactive dashboard visualization
- **Docker** for containerization

The system monitors AI decisions in real-time, tracks metrics, and detects potential biases across demographic groups.

## 🏗️ Project Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                   Stream Producer                            │
│          (Generates loan requests & predictions)             │
└─────────────────────┬───────────────────────────────────────┘
                      │
                      ▼
        ┌─────────────────────────────┐
        │   Apache Kafka Broker       │
        │  (Topic: loan_predictions)  │
        └─────────────────────────────┘
                      │
        ┌─────────────┼─────────────┐
        ▼             ▼             ▼
    ┌────────┐  ┌──────────┐  ┌────────────┐
    │Consumer│  │Governance│  │  Metrics   │
    │        │  │ Consumer │  │  Consumer  │
    └────────┘  └──────────┘  └────────────┘
        │             │             │
        └─────────────┼─────────────┘
                      ▼
        ┌─────────────────────────────┐
        │   Streamlit Dashboard       │
        │  (Real-time Visualization)  │
        └─────────────────────────────┘
```

## 📁 Project Structure

```
├── commands/                          # CLI scripts
├── data/
│   ├── loan_data.csv                 # Training dataset
│   └── eda.py                        # Exploratory Data Analysis
├── kafka_app/
│   ├── __init__.py
│   ├── producer.py                   # Basic Kafka producer
│   ├── consumer.py                   # Basic Kafka consumer
│   ├── stream_producer.py            # Main stream producer (generates loan requests)
│   ├── governance_consumer.py        # Monitors AI governance metrics
│   └── metrics_consumer.py           # Collects performance metrics
├── model/
│   ├── train_model.py                # Model training script
│   └── loan_model.pkl                # Trained ML model
├── service/
│   ├── __init__.py
│   └── predict_loan.py               # Loan prediction service
├── streamlit_app.py                  # Main dashboard application
├── governance_dashboard.py           # Governance-specific dashboard
├── docker-compose.yml                # Docker Compose configuration
├── README.md                         # This file
└── __pycache__/
```

## 🚀 Quick Start

### Prerequisites
- Python 3.8+
- Docker & Docker Compose
- Virtual Environment (recommended)

### Installation

1. **Clone or navigate to the project directory:**
```bash
cd d:\7th_sem_AI_ML\Stream_Processing\Lab_EL\Demo1
```

2. **Create and activate virtual environment:**
```bash
# Windows
python -m venv venv
venv\Scripts\activate

# Linux/Mac
python3 -m venv venv
source venv/bin/activate
```

3. **Install dependencies:**
```bash
pip install -r requirements.txt
```

### Running the Application

#### Step 1: Start Apache Kafka
```bash
docker-compose up -d
```

This starts a Kafka broker on `localhost:9092`.

#### Step 2: Start the Stream Producer
```bash
python -m kafka_app.stream_producer
```

This generates synthetic loan requests and publishes predictions to Kafka.

#### Step 3: Start Consumers (in separate terminals)

**Consumer 1 - Basic Consumer:**
```bash
python -m kafka_app.consumer
```

**Consumer 2 - Governance Monitor:**
```bash
python -m kafka_app.governance_consumer
```

**Consumer 3 - Metrics Collector:**
```bash
python -m kafka_app.metrics_consumer
```

#### Step 4: Launch Streamlit Dashboard
```bash
streamlit run streamlit_app.py
```

Access the dashboard at `http://localhost:8501`

## 🔧 Key Components

### 1. **Stream Producer** (`kafka_app/stream_producer.py`)
- Generates synthetic loan requests with realistic profiles
- Invokes the ML model for predictions
- Publishes predictions to Kafka topic: `loan_predictions`
- Ensures balanced mix of approvals and rejections (~60% approved)

**Features:**
- Generates diverse loan profiles (credit score, income, loan amount, age)
- Applies business logic for risk assessment
- Adds request metadata (timestamp, request ID)

### 2. **Loan Prediction Service** (`service/predict_loan.py`)
- Loads pre-trained Logistic Regression model
- Predicts loan approval probability
- Returns prediction confidence score
- Input features: age, income, loan_amount, credit_score

### 3. **Streamlit Dashboard** (`streamlit_app.py`)
- **Real-time metrics:** Total events, approvals, rejections
- **Demographic analysis:** Age groups, income distribution
- **Approval rates:** Tracks by demographic segments
- **Bias detection:** Identifies disparate impact patterns

### 4. **Consumers**
- **Basic Consumer:** Streams and displays all predictions
- **Governance Consumer:** Monitors fairness and bias metrics
- **Metrics Consumer:** Collects performance statistics

## 📊 Dashboard Features

The Streamlit dashboard displays:
- **Key Metrics:** Total predictions, approval rate, rejection rate
- **Demographic Breakdown:**
  - Age Group Analysis (Young, Middle, Senior)
  - Income Segment Analysis (Low, Medium, High)
  - Approval rates per segment
- **Real-time Updates:** Auto-refreshes as new predictions arrive
- **Governance Monitoring:** Tracks potential bias indicators

## 🛠️ Configuration

### Kafka Configuration (`docker-compose.yml`)
- Broker: `localhost:9092`
- Controller Quorum: `1@localhost:9093`
- Topic: `loan_predictions` (auto-created)

### Model Configuration (`service/predict_loan.py`)
- Model Path: `model/loan_model.pkl`
- Approval Threshold: 0.5 (50% probability)

## 📈 Training the Model

The model is pre-trained and stored as `loan_model.pkl`. To retrain:

1. Uncomment the code in `model/train_model.py`
2. Run: `python model/train_model.py`
3. Features: age, income, loan_amount, credit_score
4. Target: loan_approved

## 🔍 Monitoring & Governance

The system tracks:
- **Approval Rates** by demographic group
- **Potential Bias:** Disparate impact analysis
- **Confidence Scores:** Model prediction confidence
- **Request Volume:** Real-time throughput

This enables stakeholders to:
- Monitor for algorithmic bias
- Ensure fair lending practices
- Track AI decision patterns
- Generate compliance reports

## 🐛 Troubleshooting

| Issue | Solution |
|-------|----------|
| Kafka connection refused | Ensure `docker-compose up` is running and Kafka is healthy |
| Model file not found | Verify `loan_model.pkl` exists in `model/` directory |
| Streamlit not connecting to Kafka | Check `localhost:9092` is accessible |
| ModuleNotFoundError | Activate virtual environment and install requirements |

## 📦 Dependencies

Key packages:
- `kafka-python` - Kafka client
- `streamlit` - Dashboard framework
- `pandas` - Data manipulation
- `scikit-learn` - Machine learning
- `joblib` - Model serialization

See `requirements.txt` for complete list.

## 🎓 Learning Outcomes

This project demonstrates:
- Stream processing with Apache Kafka
- Real-time ML predictions
- Building trustworthy AI systems
- Bias detection in machine learning
- Dashboard development with Streamlit
- Docker containerization
- Producer-Consumer patterns

## 📝 Notes

- Synthetic data is generated for demonstration purposes
- Approval rates are controlled (~60% approved) for balanced monitoring
- The dashboard auto-connects to the Kafka broker
- All timestamps use the system's local timezone

## 🔐 Governance Compliance

This project implements:
- **Fairness Monitoring:** Tracks approval rates by demographic
- **Transparency:** All decisions logged to Kafka
- **Auditability:** Complete prediction history available
- **Explainability:** Confidence scores provided with predictions

## 📧 Contact & Support

For questions or issues, refer to the course materials or lab documentation.

---

**Last Updated:** February 2026
**Lab:** Stream Processing & Event-Driven Learning (EL)
**Semester:** 7th Sem - AI/ML





For instant start,
create virtual env.

venv\Scripts\activate

docker compose up -d

python kafka_app/governance_consumer.py

python -m kafka_app.stream_producer

streamlit run streamlit_app.py
