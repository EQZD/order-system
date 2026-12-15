import json
import os
import time

import psycopg2

from shared.events import make_consumer, make_producer, new_event, ORDERS_TOPIC, KITCHEN_TOPIC

PREP_SECONDS = int(os.getenv("PREP_SECONDS", "5"))

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.autocommit = True
cur = conn.cursor()
cur.execute("""
    CREATE TABLE IF NOT EXISTS tickets (
        order_id TEXT PRIMARY KEY,
        restaurant TEXT NOT NULL,
        items TEXT NOT NULL,
        state TEXT NOT NULL
    )
""")
cur.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY, processed_at TIMESTAMPTZ NOT NULL DEFAULT now())")

producer = make_producer()
consumer = make_consumer("restaurant-service", [ORDERS_TOPIC])

for msg in consumer:
    event = msg.value
    if event["event_type"] != "OrderPlaced":
        consumer.commit()
        continue

    order_id = event["order_id"]
    data = event["data"]
    cur.execute(
        "INSERT INTO tickets (order_id, restaurant, items, state) "
        "VALUES (%s, %s, %s, %s) ON CONFLICT (order_id) DO NOTHING RETURNING order_id",
        (order_id, data["restaurant"], json.dumps(data["items"]), "PREPARING"),
    )
    created = cur.fetchone()
    cur.execute("INSERT INTO processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING", (event["event_id"],))
    if not created:
        consumer.commit()
        continue
    print(f"[restaurant] cooking {order_id}", flush=True)

    time.sleep(PREP_SECONDS)  # simulates cooking time

    cur.execute("UPDATE tickets SET state = 'READY' WHERE order_id = %s", (order_id,))
    producer.send(
        KITCHEN_TOPIC, key=order_id,
        value=new_event("OrderReady", order_id, {"restaurant": data["restaurant"]}),
    )
    producer.flush()
    print(f"[restaurant] {order_id} ready", flush=True)
    consumer.commit()
