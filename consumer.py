import sys
import os
import random # <--- ADD THIS LINE!!!
# Fix for ModuleNotFoundError:
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from confluent_kafka import Consumer, Producer
from utils.avro_serializer import deserialize_avro, serialize_avro

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "orders"
DLQ_TOPIC = "orders-dlq"

consumer = Consumer({
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'group.id': 'order-consumer-group',
    'auto.offset.reset': 'earliest'
})

producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP})

consumer.subscribe([TOPIC])

# For real-time aggregation
total_price = 0
count = 0

print(f"Consumer started, listening on topic: {TOPIC}")

while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        print("Consumer error: ", msg.error())
        continue

    try:
        # Deserialize message (path "order.avsc" is correct for root execution)
        order = deserialize_avro("order.avsc", msg.value())
        print(f"Consumed order: {order}")
        
        # --- 1. Real-time aggregation ---
        total_price += order['price']
        count += 1
        running_avg = total_price / count
        print(f"Running average price: {running_avg:.2f}")

        # --- 2. Simulate random temporary failure ---
        if random.random() < 0.1:
            raise Exception("Temporary processing failure")

    except Exception as e:
        print(f"Error processing message: {e}")
        
        # --- 3. Retry and DLQ Logic ---
        if "Temporary" in str(e):
            print("Retrying...")
            # Retry logic: Send back to the main topic
            producer.produce(TOPIC, msg.value())
        else:
            print("Sending to DLQ")
            # DLQ logic: Send to the dead letter topic
            producer.produce(DLQ_TOPIC, msg.value())
            
        producer.flush()
        
    consumer.commit()