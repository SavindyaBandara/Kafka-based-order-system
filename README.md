# 🛒 Kafka Order Processing System with Avro, Retry, and DLQ

This repository contains a **Python-based Kafka system** designed to process simulated order messages. It demonstrates key enterprise messaging patterns, including **Avro serialization**, **real-time data aggregation**, and robust error handling using retry mechanisms and a Dead Letter Queue (DLQ).

---


This system meets all the specified criteria for the assignment:

| Requirement | Status | Implementation Details |
| :--- | :--- | :--- |
| **Kafka Producer/Consumer** | ✅ Done | Implemented using the `confluent-kafka` library in Python. |
| **Avro Serialization** | ✅ Done | All messages are serialized and deserialized using the `fastavro` library based on the `order.avsc` schema. |
| **Real-time Aggregation** | ✅ Done | The main consumer calculates and prints a **running average** of product prices. |
| **Retry Logic** | ✅ Done | **Temporary failures** (simulated 10% of the time) cause the consumer to re-produce the message back to the primary `orders` topic. |
| **Dead Letter Queue (DLQ)** | ✅ Done | **Permanent/unhandled failures** route the original message to the `orders-dlq` topic, consumed by a separate DLQ listener. |

---

## 📂 Project Structure

Your file structure, running all Python scripts from the root directory, is represented below:

kafka_order_system/

utils/

avro_serializer.py    
 
producer.py             

consumer.py            

dlq_consumer.py         

order.avsc             

requirements.txt       

### ⚙️ Setup and Installation

#### Prerequisites

* **Apache Kafka & Zookeeper:** Must be downloaded and running locally (`localhost:9092`).
* **Java:** Required to run Kafka (Java 8+).
* **Python 3:** Required for the producer/consumer scripts.

##### Install Python Dependencies

Navigate to the project root directory and install the necessary libraries:

```bash
pip install -r requirements.txt
```
##### Start Kafka Topics

Before running the application, ensure your Kafka server is running and create the primary and DLQ topics:
```bash
# Create the primary topic
kafka-topics.bat --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Create the Dead Letter Queue topic
kafka-topics.bat --create --topic orders-dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```
### 🚀 Running the System

1. Start Main Consumer (Terminal 1)
This must be started first to handle incoming messages.

```bash

python consumer.py
```
2. Start DLQ Listener (Terminal 2)
This monitors for permanently failed messages.

```bash

python dlq_consumer.py
````
3. Start Producer (Terminal 3)
This initiates the data flow.
```bash
python producer.py
````


