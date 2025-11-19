from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
import json
import time
import random

# Create a Kafka admin client
try:
    admin_client = KafkaAdminClient(
        bootstrap_servers="localhost:9092", client_id="my_admin_client"
    )

    # List current topics
    topic_list = admin_client.list_topics()
    topic_name = "transactions"

    if topic_name not in topic_list:
        print(f"Topic '{topic_name}' not found. Creating it...")
        # Create a new topic
        new_topic = NewTopic(name=topic_name, num_partitions=1, replication_factor=1)
        admin_client.create_topics(new_topics=[new_topic], validate_only=False)
        print(f"Topic '{topic_name}' created successfully.")
    else:
        print(f"Topic '{topic_name}' already exists.")

except Exception as e:
    print(f"An error occurred: {e}")

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def generate_transaction():
    return {
        "transaction_id": random.randint(1, 1000000),
        "user_id": random.randint(1, 1000),
        "amount": round(random.uniform(1.0, 1000.0), 2),
        "timestamp": int(time.time()),
        "location": random.choice(["New York", "London", "Paris", "Sydney", "Tokyo"]),
    }


while True:
    transaction = generate_transaction()
    producer.send("transactions", transaction)
    print(f"Sent: {transaction}")
    time.sleep(1)
