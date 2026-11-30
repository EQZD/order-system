import os
import time

import psycopg2

from shared.events import make_consumer, ORDERS_TOPIC, KITCHEN_TOPIC, DELIVERY_TOPIC

MESSAGES = {
    "OrderPlaced": "Your order has been received.",
    "OrderReady": "Your order is ready for pickup by a courier.",
    "CourierAssigned": "A courier is on the way to pick up your order.",
    "DeliveryCompleted": "Your order has been delivered. Enjoy!",
}

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.autocommit = True
cur = conn.cursor()
cur.execute("""
    CREATE TABLE IF NOT EXISTS notifications (
        id SERIAL PRIMARY KEY,
        order_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        message TEXT NOT NULL,
        occurred_at TIMESTAMPTZ NOT NULL
    )
""")

consumer = make_consumer(
    "notification-service", [ORDERS_TOPIC, KITCHEN_TOPIC, DELIVERY_TOPIC]
)

for msg in consumer:
    event = msg.value
    text = MESSAGES.get(event["event_type"])
    if not text:
        continue
    cur.execute(
        "INSERT INTO notifications (order_id, event_type, message, occurred_at) "
        "VALUES (%s, %s, %s, %s)",
        (event["order_id"], event["event_type"], text, event["occurred_at"]),
    )
    print(f"[notify] {event['order_id']}: {text}", flush=True)