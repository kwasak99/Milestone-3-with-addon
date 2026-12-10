# 5. Decision log

## D1. Redis Streams with a consumer group as the queue
* **Need:** hand each request to a separate worker process, and not lose work if the worker is down or crashes.
* **Options:** (a) Redis Pub/Sub; (b) Redis List with `LPUSH`/`BRPOP`; (c) Redis Streams + consumer group; (d) Celery/RQ.
* **Chosen: (c).** Pub/Sub drops messages when nobody is listening, which fails the worker-down test. A List loses the
  item if the worker pops it and then crashes (the reliable variant needs extra bookkeeping). Streams keep messages until
  acknowledged, track what each consumer holds (`XPENDING`), and reclaim abandoned work (`XAUTOCLAIM`), and several workers
  can share one group. Celery hides the delivery behaviour I have to explain.
* **Trade-off:** delivery is at-least-once, so the worker must be idempotent (it is, D3). Streams are a little more
  complex than a List.

## D2. Seat counting with a row lock on the event, plus a database CHECK
* **Need:** no overselling even with many simultaneous workers.
* **Options:** (a) count confirmed rows then insert; (b) `SERIALIZABLE` transactions with retries; (c) atomic counter in
  Redis; (d) `SELECT … FOR UPDATE` on the event row with a stored `confirmed_count`, plus `CHECK (confirmed_count <= capacity)`.
* **Chosen: (d).** (a) has a check-then-act race. (c) would make Redis, a second store, the authority on seats, and it could
  disagree with PostgreSQL after a crash. (b) works but needs retry logic for serialization failures. (d) is simple, serialises
  only per event, and the `CHECK` stops oversells even if the application code is wrong.
* **Trade-off:** all decisions for one event are sequential. That is fine at campus scale and is exactly the property we want.
  The counter is redundant data, so `/api/report` verifies it against the real rows.

## D3. Idempotency by client `request_id` plus a partial unique index
* **Need:** a retry, double-click or re-delivered message must never take a second seat.
* **Options:** (a) disable the button in the UI; (b) dedupe in API memory or Redis; (c) unique key and unique index in PostgreSQL.
* **Chosen: (c).** UI-only protection fails the moment someone calls the API directly; in-memory dedupe is lost on
  restart and is not shared between API copies. Database constraints are checked at the single point every writer must pass.
  The worker additionally skips rows that are no longer `PENDING`.

## D4. Asynchronous: reply `202 PENDING`, with PostgreSQL as the outbox
* **Need:** never report an unconfirmed reservation as successful, even when Redis or the worker is down.
* **Options:** (a) process synchronously in the API; (b) enqueue first, write the row later; (c) write the `PENDING` row first, then enqueue, with a sweeper.
* **Chosen: (c).** (a) would not use the required Redis path and couples client latency to processing. (b) can lose a
  request that was accepted but never stored. With (c) the request is durable before it is queued; if the enqueue fails the
  API says 503 and "NOT confirmed", and the worker's sweeper re-queues stale `PENDING` rows later.
* **Trade-off:** clients must poll for the final status, and a request can sit `PENDING` during an outage. That is the honest
  state, and the UI shows it as such.
