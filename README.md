# Kafka-Based Feedback Analysis System

## 📌 Project Overview
This project implements an event-driven feedback processing system using Kafka.
User feedback is submitted through a REST API, processed asynchronously by a worker,
analyzed for sentiment, and stored in a MySQL database.

---

## 🏗️ Architecture
- Flask REST API (Producer)
- Apache Kafka (Message Broker)
- Worker Service (Consumer + Sentiment Analysis)
- MySQL Database (Persistent Storage)
- Docker & Docker Compose (Containerization)

---

## 🔄 Data Flow
1. Client sends feedback to the Flask API.
2. API publishes the feedback message to a Kafka topic.
3. Worker service consumes the message from Kafka.
4. Worker performs sentiment analysis using NLTK (VADER).
5. Analyzed results are stored in MySQL.
6. API provides a GET endpoint to retrieve stored feedback.

---

## 🧪 API Endpoints

### Health Check
```

GET /health

```

### Submit Feedback
```

POST /feedback

````

**Request Body**
```json
{
  "feedback": "The service was very good"
}
````

### Read Feedback

```
GET /feedback
```

---

## 🗄️ Database Schema

**Database:** `feedback_db`
**Table:** `feedback_analysis`

| Column     | Description                   |
| ---------- | ----------------------------- |
| message_id | Primary Key                   |
| feedback   | Feedback text                 |
| sentiment  | positive / negative / neutral |
| created_at | Timestamp                     |
| updated_at | Timestamp                     |

---

## ▶️ How to Run the Project

Start all services:

```bash
docker compose up -d --build
```

Verify running containers:

```bash
docker ps
```

---

## ✅ Testing & Verification

* API tested using `curl`
* Kafka topic verified using `kafka-console-consumer`
* Worker logs verified using `docker logs`
* Database verified using MySQL queries
* GET API verified to return stored feedback

---

## 🧠 Key Concepts Used

* Event-driven architecture
* Asynchronous processing
* Kafka producer and consumer
* Sentiment analysis using NLTK (VADER)
* Dockerized microservices

---
