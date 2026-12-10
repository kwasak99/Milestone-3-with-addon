# 2. Data model

PostgreSQL owns all authoritative data (`db/init/01_schema.sql`). Redis holds only transient messages.

```mermaid
erDiagram
  EVENTS ||--o{ RESERVATIONS : "has"
  ATTENDEES ||--o{ RESERVATIONS : "makes"
  EVENTS {
    serial id PK
    text name UK
    text campus
    int capacity "CHECK > 0"
    int confirmed_count "CHECK >= 0 AND <= capacity"
    bool is_test_fixture
  }
  ATTENDEES {
    serial id PK
    text student_code UK "CHECK ~ ^S[0-9]{5}$"
    text full_name
  }
  RESERVATIONS {
    uuid id PK
    uuid request_id UK "idempotency key"
    int event_id FK
    int attendee_id FK
    text status "PENDING|CONFIRMED|REJECTED"
    text reason "EVENT_FULL|PROCESSING_ERROR|null"
    timestamptz created_at
    timestamptz updated_at
  }
```

## Entities, keys and ownership
| Table | Key(s) | Owner of changes | Notes |
|---|---|---|---|
| `events` | PK `id`; UK `name` | seed/admin writes `name, campus, capacity`; **only the worker** changes `confirmed_count` | `confirmed_count` is a denormalised counter that makes the capacity check a single locked row read |
| `attendees` | PK `id`; UK `student_code` | seed/admin | fictional people, ID format enforced by `CHECK` |
| `reservations` | PK `id` (server UUID); UK `request_id` (client UUID); FKs to events and attendees | API inserts (`PENDING`); **only the worker** moves status to `CONFIRMED`/`REJECTED` | status is the single source of truth the client reads |

**Lifecycle:** `PENDING → CONFIRMED` or `PENDING → REJECTED`. Both end states are final. A rejected person may submit a new
request (new `request_id`); that creates a new row.

## How the model enforces each rule
| Rule | Mechanism in the data model |
|---|---|
| Never exceed capacity | `CHECK (confirmed_count <= capacity)` plus the worker's `SELECT … FOR UPDATE` on the event row. Two workers cannot both take the last seat: the second waits for the lock, then sees the full count. |
| One confirmed seat per attendee per event | Partial unique index `(event_id, attendee_id) WHERE status IN ('PENDING','CONFIRMED')`. It also blocks a second in-flight request, so there can never be two live rows to confirm. |
| Same logical request never takes a second seat | `UNIQUE(request_id)`; API uses `ON CONFLICT DO NOTHING` and returns the existing row. Worker skips any row not in `PENDING`, so a re-delivered message is harmless. |
| Consistent if processing fails | Counter increment and status change are one transaction; a crash before commit leaves both untouched. |
| Invalid input changes nothing | FKs and `CHECK`s reject bad rows; the API also validates first, so no row is created for bad input. |
| Counter cannot silently drift | `GET /api/report` compares `confirmed_count` with `count(status='CONFIRMED')` for every event. |

Why a partial index and not `UNIQUE(event_id, attendee_id)`: a plain unique key would permanently block someone whose
request was rejected for a full event from ever trying again; the partial index only guards live rows.
