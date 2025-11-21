import sys
import os
import time
from confluent_kafka import Consumer
# Fix for ModuleNotFoundError by adding the parent directory to the path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from utils.avro_serializer import deserialize_avro

# --- Kafka Configuration ---
KAFKA_BOOTSTRAP = "localhost:9092"
DLQ_TOPIC = "orders-dlq"

# --- Consumer Initialization (The missing part!) ---
consumer = Consumer({
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': 'dlq-consumer-group',
    'auto.offset.reset': 'earliest' # Start reading from the beginning of the topic
})

consumer.subscribe([DLQ_TOPIC])

print(f"DLQ Consumer started, listening on topic: {DLQ_TOPIC}")

while True:
    # 1. Poll for messages (wait up to 1.0 second)
    msg = consumer.poll(1.0)
    
    if msg is None:
        continue
    if msg.error():
        print(f"Consumer error: {msg.error()}")
        continue

    try:
        # 2. Deserialize the message using the shared Avro schema
        # The path "order.avsc" is correct since the file is in the root directory
        order = deserialize_avro("order.avsc", msg.value())
        
        # 3. Log the permanently failed message
        print(f"--- DLQ Order Processed ---")
        print(f"Order ID: {order['orderId']}")
        print(f"Product: {order['product']}")
        print(f"Price: ${order['price']:.2f}")
        print("---------------------------")

    except Exception as e:
        # This catches errors if the message itself is corrupted (like the EOFError you saw)
        print(f"CRITICAL DLQ ERROR: Could not process corrupt message. Skipping. Error: {e}")
        # We don't retry or put it back, as it's already in the DLQ.
        
    # Commit the offset to confirm the message was successfully processed/logged
    consumer.commit()