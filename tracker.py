from confluent_kafka import Consumer
import json
import uuid
import time


consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order_tracker_group',
    'auto.offset.reset': 'earliest'
}   

consumer =  Consumer(consumer_config)

consumer.subscribe(['orders'])

print("Kafka consumer initialized successfully!")   

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        order = json.loads(msg.value().decode('utf-8'))
        print(f"Received order: {order}")

except KeyboardInterrupt:
    print("Consumer interrupted by user.")
finally:
    consumer.close()
    print("Kafka consumer closed.")


