# 1. Architecture

```mermaid
flowchart LR
  subgraph Untrusted["Untrusted zone: user's browser/device"]
    B[Browser client<br/>HTML + JS]
  end
  subgraph Net["Trusted zone: Docker network 'default' (internal DNS names)"]
    A["api (FastAPI/uvicorn)<br/>:8000"]
    W["worker (Python)<br/>no listening port"]
    R[("redis :6379<br/>Stream reservation_requests<br/>group processors")]
    P[("postgres :5432<br/>db fanfest")]
  end
  B -- "HTTP/JSON  host:8000 -> api:8000" --> A
  A -- "SQL (psycopg3)  postgres:5432<br/>validate, insert PENDING" --> P
  A -- "RESP: XADD  redis:6379" --> R
  W -- "RESP: XREADGROUP / XACK / XAUTOCLAIM / XADD(sweeper)" --> R
  W -- "SQL: lock event, decide, commit" --> P
  B -. "poll GET /api/reservations/{id}" .-> A
```

## Components
| Process (compose service) | Responsibility | Inbound interface | Outbound calls | Published to host |
|---|---|---|---|---|
| **browser** (not a container) | Show availability, send one request per click, display status | none | `HTTP/1.1 + JSON` to `api:8000` | n/a |
| **api** | Serve the UI, validate input, record the request as `PENDING`, enqueue it, answer status queries, integrity report | `HTTP :8000` (`/api/*`, `/docs`, static UI) | `postgres:5432` (SQL), `redis:6379` (XADD) | **8000** |
| **worker** | Make the seat decision: confirm or reject; recover abandoned messages; re-queue stale `PENDING` rows | none (it only pulls) | `redis:6379` (consume), `postgres:5432` (SQL) | none |
| **redis** | Durable-ish work queue (Stream + consumer group), AOF persistence | `RESP :6379` | none | none |
| **postgres** | Authoritative events, attendees, reservations, constraints | `PostgreSQL wire :5432` | none | none |

**Direction of communication:** the browser only ever talks to the API. The API and the worker never talk to each other
directly; they coordinate through Redis (message) and PostgreSQL (state). Redis and PostgreSQL never initiate connections.
The worker is a *consumer that pulls*, so it can be stopped without the API noticing; work simply waits in the stream.

## Trust boundaries
1. **Internet/browser → API (main boundary).** Everything from the browser is untrusted, including the student ID, event id
   and request id. The API re-validates all of it; no rule depends on what the page displays.
2. **API/worker → data stores.** Only containers on the compose network can reach `postgres` and `redis`; neither port is
   published to the host, so a person on the same Wi-Fi cannot connect to them.
3. **Redis is lower-trust than PostgreSQL for data.** The stream carries only identifiers. The worker re-reads the reservation
   from PostgreSQL and never trusts anything in a message for seat decisions, so a forged or replayed message cannot
   create or confirm a reservation that has no `PENDING` row.

## Data-store access needed
| Component | PostgreSQL | Redis |
|---|---|---|
| browser | none | none |
| api | SELECT events/attendees/reservations; INSERT reservations | `XADD`, `PING` |
| worker | SELECT/UPDATE reservations (status/reason); UPDATE `events.confirmed_count` | `XGROUP CREATE`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`, `XPENDING`, `XADD` (sweeper) |

*Known gap:* in this prototype both services use one database user. Production should use two roles that match the table
above (API cannot update `events`; worker cannot insert reservations) and a Redis ACL per service.

## What a single computer means
All five pieces run on one laptop. Containers protect against a *process* crash (`restart: unless-stopped`), not against
losing the machine, disk or Docker engine.
