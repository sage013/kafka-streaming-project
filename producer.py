
import uuid
import json

from confluent_kafka import Producer, KafkaException


# 1. Kafka configuration
producer_config = {
    'bootstrap.servers': 'localhost:9092'
}

try:
    producer = Producer(producer_config)
    print("Kafka producer initialized successfully!")

except Exception as e:
    print(f"Producer initialization failed: {e}")
    raise SystemExit(1)


# 2. Delivery callback
def delivery_report(err, message):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(
            f"Message delivered successfully: "
            f"{message.topic()} [partition {message.partition()}]"
        )


# 3. Generate sample orders
orders = [
    {
        'order_id': uuid.uuid4().hex,
        'customer_id': uuid.uuid4().hex,
        'amount': 100.0
    },
    {
        'order_id': uuid.uuid4().hex,
        'customer_id': uuid.uuid4().hex,
        'amount': 4854856.0
    },
    {
        'order_id': uuid.uuid4().hex,
        'customer_id': uuid.uuid4().hex,
        'amount': 300.0
    }
]


# 4. Send orders to Kafka
try:
    for order in orders:

        producer.produce(
            topic='orders',
            key=order['order_id'],
            value=json.dumps(order),
            callback=delivery_report
        )

        producer.poll(0)

        print(f"Sending order: {order['order_id']}")

    # Wait for pending messages
    remaining = producer.flush(timeout=10)

    if remaining > 0:
        print(f"Warning: {remaining} messages were not delivered!")

    else:
        print("All messages delivered successfully!")

except BufferError as e:
    print(f"Producer queue is full: {e}")
    producer.flush(timeout=10)

except KafkaException as e:
    print(f"Kafka error: {e}")

except Exception as e:
    print(f"Unexpected error: {e}")
