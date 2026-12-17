import json
import os
import time
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

ORDERS_TOPIC = "orders.events"
KITCHEN_TOPIC = "kitchen.events"
DELIVERY_TOPIC = "delivery.events"


def new_event(event_type: str, order_id: str, data: dict) -> dict:
    return {
        "schema_version": 1,
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "order_id": order_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }


def make_producer(retries: int = 30) -> KafkaProducer:
    for _ in range(retries):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                key_serializer=lambda k: k.encode(),
                value_serializer=lambda v: json.dumps(v).encode(),
                acks="all",
            )
        except NoBrokersAvailable:
            time.sleep(2)
    raise RuntimeError("Kafka broker not reachable")


def make_consumer(group_id: str, topics: list[str]) -> KafkaConsumer:
    for _ in range(retries := 30):
        try:
            return KafkaConsumer(
                *topics,
                bootstrap_servers=BOOTSTRAP,
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda v: json.loads(v.decode()),
            )
        except NoBrokersAvailable:
            time.sleep(2)
    raise RuntimeError("Kafka broker not reachable")
