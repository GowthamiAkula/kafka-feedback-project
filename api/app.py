from flask import Flask, jsonify, request
from kafka import KafkaProducer
import json
import uuid
import mysql.connector

app = Flask(__name__)

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC_NAME = "customer_feedback_events"

# MySQL Connection
def get_db_connection():
    return mysql.connector.connect(
        host="mysql",
        user="root",
        password="root",
        database="feedback_db"
    )

@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "API is running"}), 200

@app.route("/feedback", methods=["POST"])
def submit_feedback():
    data = request.get_json()

    if not data or "feedback" not in data:
        return jsonify({"error": "feedback field is required"}), 400

    message_id = str(uuid.uuid4())

    message = {
        "message_id": message_id,
        "feedback": data["feedback"]
    }

    producer.send(TOPIC_NAME, message)
    producer.flush()

    return jsonify({
        "message": "Feedback received",
        "message_id": message_id
    }), 202

@app.route("/feedback", methods=["GET"])
def get_feedback():
    sentiment = request.args.get("sentiment")
    limit = request.args.get("limit", type=int)
    offset = request.args.get("offset", type=int, default=0)

    conn = get_db_connection()
    cursor = conn.cursor(dictionary=True)

    query = """
        SELECT message_id, feedback, sentiment, created_at
        FROM feedback_analysis
    """
    params = []

    if sentiment:
        query += " WHERE sentiment = %s"
        params.append(sentiment)

    query += " ORDER BY created_at DESC"

    if limit:
        query += " LIMIT %s OFFSET %s"
        params.extend([limit, offset])

    cursor.execute(query, tuple(params))
    rows = cursor.fetchall()

    cursor.close()
    conn.close()

    return jsonify(rows), 200


@app.route("/feedback/<message_id>", methods=["GET"])
def get_feedback_by_id(message_id):
    conn = get_db_connection()
    cursor = conn.cursor(dictionary=True)

    cursor.execute(
        """
        SELECT message_id, feedback, sentiment, created_at
        FROM feedback_analysis
        WHERE message_id = %s
        """,
        (message_id,)
    )

    row = cursor.fetchone()

    cursor.close()
    conn.close()

    if not row:
        return jsonify({"error": "Feedback not found"}), 404

    return jsonify(row), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
