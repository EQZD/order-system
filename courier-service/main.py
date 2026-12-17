import os
import random
import time

import psycopg2

from shared.events import make_consumer, make_producer, new_event, KITCHEN_TOPIC, DELIVERY_TOPIC

DELIVERY_SECONDS = int(os.getenv("DELIVERY_SECONDS", "8"))
COURIERS = ["Aigerim", "Bekzat", "Dana", "Timur"]

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.autocommit = True
cur = conn.cursor()
cur.execute("""
    CREATE TABLE IF NOT EXISTS deliveries (
        order_id TEXT PRIMARY KEY,
        courier TEXT NOT NULL,
        state TEXT NOT NULL
    )
""")
cur.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY, processed_at TIMESTAMPTZ NOT NULL DEFAULT now())")

producer = make_producer()
consumer = make_consumer("courier-service", [KITCHEN_TOPIC])

for msg in consumer:
    event = msg.value
    if event["event_type"] != "OrderReady":
        consumer.commit()
        continue

    order_id = event["order_id"]
    cur.execute("INSERT INTO processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING event_id", (event["event_id"],))
    if not cur.fetchone():
        consumer.commit()
        continue
    courier = random.choice(COURIERS)
    cur.execute(
        "INSERT INTO deliveries (order_id, courier, state) VALUES (%s, %s, %s) "
        "ON CONFLICT (order_id) DO NOTHING RETURNING order_id",
        (order_id, courier, "ASSIGNED"),
    )
    if not cur.fetchone():
        consumer.commit()
        continue
    producer.send(
        DELIVERY_TOPIC, key=order_id,
        value=new_event("CourierAssigned", order_id, {"courier": courier}),
    )
    producer.flush()
    print(f"[courier] {courier} assigned to {order_id}", flush=True)

    time.sleep(DELIVERY_SECONDS)  # simulates the trip

    cur.execute("UPDATE deliveries SET state = 'DELIVERED' WHERE order_id = %s", (order_id,))
    producer.send(
        DELIVERY_TOPIC, key=order_id,
        value=new_event("DeliveryCompleted", order_id, {"courier": courier}),
    )
    producer.flush()
    print(f"[courier] {order_id} delivered", flush=True)
    consumer.commit()
