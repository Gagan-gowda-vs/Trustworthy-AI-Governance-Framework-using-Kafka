create virtual env.

venv\Scripts\activate

docker compose up -d

python kafka_app/governance_consumer.py

python -m kafka_app.stream_producer

streamlit run streamlit_app.py
