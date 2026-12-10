# 3. Message contract

## 3.1 Client → API: `POST /api/reservations`
`Content-Type: application/json`

| Field | Type | Required | Validation | Meaning |
|---|---|---|---|---|
| `student_code` | string | yes | regex `^S\d{5}$`; must exist in `attendees` | who is asking |
| `event_id` | integer | yes | `> 0`; must exist in `events` | which event (one seat per request) |
| `request_id` | UUID string | no* | valid UUID; if reused it must match the same student+event | idempotency key for this *logical* request |

\*May also be sent as header `Idempotency-Key`. If neither is sent the server invents one (then retries are not
deduplicated by key, but the unique index still prevents a second live reservation). The web client always sends one.

### Responses
| HTTP | When | Body (key fields) | Client must show |
|---|---|---|---|
| **202** | accepted and queued | reservation object, `status:"PENDING"`, `duplicate` | **Pending, not confirmed** |
| **200** | duplicate of an already decided request | reservation object, `status` CONFIRMED/REJECTED, `duplicate:true` | that final status |
| **503** | queue or DB unavailable | Redis down: reservation object with `status:"PENDING"` and `error:"queue_unavailable"`. DB down: `{error:"database_unavailable"}`, no id | **Not confirmed.** Retry later |
| **404** | `event_not_found` / `attendee_not_found` | `{error, message}` | error, nothing created |
| **409** | `request_id_reused` for different data | `{error, message}` | error, nothing created |
| **422** | validation failed | `{error:"validation_failed", message, details:[{field,message}]}` | field errors, nothing created |

Reservation object: `id, request_id, status, reason, created_at, updated_at, event_id, event_name, student_code, duplicate, message`.

### Status meanings
| Status | Meaning | Final? | Seat held? |
|---|---|---|---|
| `PENDING` | recorded in PostgreSQL, not yet decided | no | **no** |
| `CONFIRMED` | worker committed the seat | yes | **yes** |
| `REJECTED` | worker decided no; `reason` = `EVENT_FULL` or `PROCESSING_ERROR` | yes | no |

### Retrieval
`GET /api/reservations/{id}` (one), `GET /api/reservations?student_code=S10001` (filter by `student_code`, `event_id`, `status`),
`GET /api/events` (availability), `GET /api/report` (integrity), `GET /api/health` (per-dependency `up/down`).

## 3.2 API → Worker: Redis Stream `reservation_requests`
Written with `XADD`, read by consumer group `processors`. All stream values are strings.

| Field | Type | Meaning |
|---|---|---|
| `v` | string `"1"` | contract version |
| `reservation_id` | UUID | **the only field the worker acts on**: it looks up the row in PostgreSQL |
| `request_id` | UUID | the client's idempotency key, carried for log correlation |
| `enqueued_at` | ISO-8601 UTC, or `"sweeper"` | when published (`sweeper` = re-queued by the recovery sweep) |

Delivery: **at-least-once**. A message is acknowledged (`XACK`) only after the PostgreSQL commit; unacknowledged messages
idle > 15 s are claimed by another consumer (`XAUTOCLAIM`). Consumers must be idempotent, and they are (non-`PENDING`
rows are skipped). Duplicate messages are expected and harmless. After 5 failed deliveries the reservation is rejected as
`PROCESSING_ERROR`.

## 3.3 Connecting logs to one request
`request_id` is created in the browser and appears in all of these:

| Where | Evidence |
|---|---|
| API log | `request_id=… received …` and `request_id=… reservation_id=… stored=PENDING enqueued` |
| Redis message | field `request_id` (visible with `XRANGE`) |
| Worker log | `request_id=… reservation_id=… msg=<stream id> decision=CONFIRMED` |
| PostgreSQL | `reservations.request_id` |
| HTTP response | `request_id` and `id` in every reservation object |

Search all services at once: `docker compose logs api worker | grep <request_id>`. The server-generated `reservation_id`
is the second join key, and the stream message id (`msg=`) ties a log line to a specific delivery.
