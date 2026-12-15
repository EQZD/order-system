# Order System: Data Intensive Application

An event-driven food ordering demo built with FastAPI, PostgreSQL, Kafka, and Docker Compose. Each service owns its database; services exchange versionable JSON events through Kafka instead of querying another service's tables.

## Start and demonstrate

```powershell
docker compose up --build
```

Create an order:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8000/orders -ContentType 'application/json' -Body '{"customer":"Aida","restaurant":"Green Bowl","items":["Soup","Tea"]}'
```

Use the returned `id` to poll `http://localhost:8000/orders/{id}`. The status should progress through `PLACED`, `READY`, `ON_THE_WAY`, and `DELIVERED`. Service logs show the event-driven handoffs. Stop the stack with `Ctrl+C`; `docker compose down` removes containers, while `docker compose down -v` also deletes demo data.

## Architecture and data flow

```mermaid
flowchart LR
  Client -->|HTTP JSON| O[Order Service / FastAPI]
  O -->|SQL transaction: order + outbox| OD[(Orders PostgreSQL)]
  O -->|outbox publisher, keyed by order_id| K[Kafka]
  K -->|orders.events| R[Restaurant Service]
  R --> RD[(Restaurant PostgreSQL)]
  R -->|kitchen.events| K
  K -->|kitchen.events| C[Courier Service]
  C --> CD[(Courier PostgreSQL)]
  C -->|delivery.events| K
  K -->|all event topics| N[Notification Service]
  N --> ND[(Notification PostgreSQL)]
  K -->|kitchen + delivery events| O
```

Order service owns order state and serves reads. Restaurant owns kitchen tickets, courier owns assignments, and notification owns notification history. The service databases are isolated. Kafka keys events by `order_id`, so events for an order map to the same partition and retain per-order ordering. The demo sets three partitions; Kafka distributes different order keys among them.

## Data models, storage, queries, and formats

- `orders`: UUID text primary key, customer, restaurant, JSON-encoded item list, status, and update timestamp. The read endpoint performs an indexed equality lookup by primary key.
- `outbox`: event ID primary key, topic, message key, JSONB payload, creation time, and publication time. Unpublished rows are selected in batches using `FOR UPDATE SKIP LOCKED`.
- `tickets` and `deliveries`: one row per order, enforced by `order_id` primary keys. `ON CONFLICT DO NOTHING` makes creation repeat-safe.
- `notifications`: append-only user-facing event history. Each consumer also records event IDs in `processed_events`, protected by a primary key.
- HTTP request/response bodies and Kafka event payloads use UTF-8 JSON. Event envelopes contain `event_id`, `event_type`, `order_id`, UTC `occurred_at`, and a `data` object. SQL uses parameterized queries; timestamps use PostgreSQL `TIMESTAMPTZ`.

## Reliability, transactions, and consistency

Placing an order and inserting its `OrderPlaced` event into the outbox happen in one PostgreSQL transaction. This avoids the dual-write gap where the order commits but Kafka publish fails. The publisher sends pending rows and marks them published only after Kafka acknowledges. A crash between Kafka acknowledgment and the database mark can publish the same event again, so consumers use event IDs and unique constraints for idempotency. Consumers commit Kafka offsets only after processing, giving at-least-once delivery with deduplicated local effects, not global exactly-once processing.

Each service transaction is local to its own database; the order lifecycle is a saga-like sequence of events and local state changes. Order status is eventually consistent with kitchen and courier state. A failed service can resume from Kafka's retained messages. If Kafka is unavailable, order creation can still commit to the outbox and publication resumes after recovery. If a consumer crashes before offset commit, Kafka may redeliver the message. Poison messages currently stop a consumer and need a production dead-letter/retry policy.

## Replication and partitioning

Kafka runs as a three-node KRaft cluster with replication factor 3 and `min.insync.replicas=2`. Topic producers use `acks=all`; a write is acknowledged when all replicas currently in the ISR have received it, and the broker requires at least two in-sync replicas for writes. Each topic has three partitions, with each partition's replicas spread across the brokers. If one broker fails, the other two can elect/retain a leader and continue accepting writes; if fewer than two replicas are in sync, writes pause rather than acknowledging a potentially unsafe write. Kafka volumes preserve broker data across container restarts.

The notification history table is PostgreSQL range-partitioned by `occurred_at`: events during 2026 go to `notifications_2026`, and other dates go to `notifications_default`. This is database partitioning within one PostgreSQL instance; it does not provide replication or node-level fault tolerance. The four service databases are data ownership boundaries, not shards of one shared database.

The orders PostgreSQL database has physical streaming replication: `order-db` is the primary and `order-db-replica` is an asynchronous, read-only standby on port 5437. The standby is initialized with `pg_basebackup` and follows WAL from the primary. The order service continues to write and read from the primary; the standby is available for read-only inspection and demonstrates replication lag/replay. Asynchronous replication can briefly lose the latest acknowledged writes if the primary fails before WAL reaches the standby. There is no automatic promotion or failover, so recovery requires a controlled manual promotion and application connection change. The restaurant, courier, and notification databases remain single instances.

The notification history table is PostgreSQL range-partitioned by `occurred_at`: events during 2026 go to `notifications_2026`, and other dates go to `notifications_default`. This is database partitioning within one PostgreSQL instance; it does not provide replication or node-level fault tolerance. The four service databases are data ownership boundaries, not shards of one shared database.

To demonstrate Kafka replication, run `docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic orders.events` and show `ReplicationFactor: 3` and three broker IDs in each `Replicas` and `Isr` field. Stop one broker with `docker compose stop kafka-2`; each partition should retain two ISR members, and order creation should continue. Restart it with `docker compose start kafka-2` and observe ISR return to three.

To demonstrate PostgreSQL replication, create an order and compare `SELECT count(*) FROM orders` on `order-db` and `order-db-replica`. On the primary, query `SELECT application_name, state, sync_state, sent_lsn, replay_lsn FROM pg_stat_replication;`; on the standby, run `SELECT pg_is_in_recovery();`. The expected state is `streaming`, `async`, and `true` on the standby. To inspect replication lag, query `pg_wal_lsn_diff(sent_lsn, replay_lsn)` from `pg_stat_replication`.

## Limits and next steps

This is an exam-scale demo, not a production deployment: credentials are for local development, Kafka uses plaintext, there is no authentication, schema registry, dead-letter topic, metrics, or external notification provider, and the simulated cooking/delivery waits block each service's single consumer loop. A production version should add validated event schemas and versioning, bounded retries and dead-letter handling, observability, secrets, security, migrations, and multiple workers. Changing partition counts can change key-to-partition mapping; plan repartitioning carefully when strict event ordering matters.

## Defense checklist

1. Submit an order, inspect the order row and outbox row, and follow the Kafka-driven service logs through delivery.
2. Explain why the outbox makes the order write and event intent atomic, and why delivery is still at least once.
3. Show the primary keys and duplicate handling in each database; explain the JSON event envelope and parameterized SQL.
4. Explain per-order partition ordering and Kafka replication factor 3; demonstrate that writes continue with one broker down and pause if fewer than two replicas remain in sync.
5. Discuss eventual consistency, local transactions, consumer retries, and what happens when Kafka or a consumer goes down.
6. Show PostgreSQL `pg_stat_replication`, the standby's `pg_is_in_recovery()`, and explain asynchronous replay lag and the lack of automatic failover.

## Team

Add the two team members' names here before submission.
