import json
import os
import threading
import uuid

import psycopg2
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from shared.events import (
    make_consumer, make_producer, new_event,
    ORDERS_TOPIC, KITCHEN_TOPIC, DELIVERY_TOPIC,
)

app = FastAPI()
producer = make_producer()

STATUS_BY_EVENT = {
    "OrderReady": "READY",
    "CourierAssigned": "ON_THE_WAY",
    "DeliveryCompleted": "DELIVERED",
}


def get_conn():
    return psycopg2.connect(os.environ["DATABASE_URL"])


with get_conn() as conn, conn.cursor() as cur:
    cur.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            id TEXT PRIMARY KEY,
            customer TEXT NOT NULL,
            restaurant TEXT NOT NULL,
            items TEXT NOT NULL,
            status TEXT NOT NULL,
            updated_at TIMESTAMPTZ DEFAULT now()
        )
    """)


class OrderIn(BaseModel):
    customer: str
    restaurant: str
    items: list[str]


@app.post("/orders", status_code=201)
def place_order(body: OrderIn):
    order_id = str(uuid.uuid4())
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO orders (id, customer, restaurant, items, status) "
            "VALUES (%s, %s, %s, %s, %s)",
            (order_id, body.customer, body.restaurant, json.dumps(body.items), "PLACED"),
        )
    event = new_event("OrderPlaced", order_id, {
        "customer": body.customer,
        "restaurant": body.restaurant,
        "items": body.items,
    })
    producer.send(ORDERS_TOPIC, key=order_id, value=event)
    producer.flush()
    return {"id": order_id, "status": "PLACED"}


@app.get("/orders/{order_id}")
def get_order(order_id: str):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id, customer, restaurant, items, status FROM orders WHERE id = %s",
            (order_id,),
        )
        row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Order not found")
    return {
        "id": row[0], "customer": row[1], "restaurant": row[2],
        "items": json.loads(row[3]), "status": row[4],
    }


def status_listener():
    consumer = make_consumer("order-status-updater", [KITCHEN_TOPIC, DELIVERY_TOPIC])
    for msg in consumer:
        event = msg.value
        status = STATUS_BY_EVENT.get(event["event_type"])
        if not status:
            continue
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE orders SET status = %s, updated_at = now() WHERE id = %s",
                (status, event["order_id"]),
            )
        print(f"[order] {event['order_id']} -> {status}", flush=True)


threading.Thread(target=status_listener, daemon=True).start()