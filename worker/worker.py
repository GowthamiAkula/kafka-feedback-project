from kafka import KafkaConsumer
import json
import time
import mysql.connector
from mysql.connector import Error
from nltk.sentiment.vader import SentimentIntensityAnalyzer

print("Worker starting...", flush=True)

# Kafka Consumer
consumer = KafkaConsumer(
    "customer_feedback_events",
    bootstrap_servers="kafka:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="feedback-worker-group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

# Sentiment Analyzer
analyzer = SentimentIntensityAnalyzer()

# MySQL Connection
def get_db_connection():
    return mysql.connector.connect(
        host="mysql",
        user="root",
        password="root",
        database="feedback_db"
    )

def analyze_sentiment(text):
    score = analyzer.polarity_scores(text)["compound"]
    if score > 0.05:
        return "positive"
    elif score < -0.05:
        return "negative"
    else:
        return "neutral"

print("Worker connected to Kafka. Waiting for messages...", flush=True)

for message in consumer:
    data = message.value
    message_id = data["message_id"]
    feedback = data["feedback"]
    sentiment = analyze_sentiment(feedback)

    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            """
            INSERT INTO feedback_analysis (message_id, feedback, sentiment)
            VALUES (%s, %s, %s)
            """,
            (message_id, feedback, sentiment)
        )

        conn.commit()
        print(f"Stored: {message_id} | Sentiment: {sentiment}", flush=True)

    except Error as e:
        print(f"Skipped duplicate or DB error for {message_id}", flush=True)

    finally:
        if conn.is_connected():
            cursor.close()
            conn.close()

    time.sleep(1)
