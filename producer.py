import sys
import os
import time
import random
import uuid
from confluent_kafka import Producer

# Add the current directory (which contains the 'utils' folder) to the system path
# This fixes the ModuleNotFoundError when running from the root folder.
sys.path.append(os.path.dirname(os.path.abspath(__file__))) 

# This import now works correctly
from utils.avro_serializer import serialize_avro

# --- Kafka Configuration ---
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "orders"

# Initialize Producer
p = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP})

def delivery_report(err, msg):
    """Callback function called once for each message produced."""
    if err:
        print(f"Message failed delivery: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

products = ["Item1", "Item2", "Item3"]

print("Starting Kafka Producer...")

while True:
    # 1. Create the Order Message
    order = {
        "orderId": str(uuid.uuid4()),
        "product": random.choice(products),
        "price": round(random.uniform(10, 100), 2)
    }

    try:
        # 2. Serialize the message using Avro
        # "order.avsc" is the correct path since the schema file is in the root directory.
        avro_message = serialize_avro("order.avsc", order)
        
        # 3. Produce to Kafka
        p.produce(TOPIC, avro_message, callback=delivery_report)
        
        # Poll/Flush to ensure messages are sent
        p.poll(0)
        p.flush()
        
        time.sleep(1)
        
    except FileNotFoundError:
        print("\n!!! ERROR: Schema file not found. Ensure 'order.avsc' is in the current directory. !!!\n")
        time.sleep(5)
    except Exception as e:
        # This will catch the fastavro._schema_common.UnknownType error if the schema file is malformed
        print(f"\n!!! MAJOR ERROR: Failed to serialize message or schema is invalid: {e} !!!\n")
        print("Please verify the content of your 'order.avsc' file is valid JSON (use double quotes for all keys).\n")
        time.sleep(5)