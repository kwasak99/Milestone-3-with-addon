# 4 & 5. First complete path, with the fictional data loaded

Reproduce (clean start):
```bash
docker compose down -v && docker compose up --build -d
python scripts/tools.py trace S10024          # one request, client -> API -> Redis -> worker -> PostgreSQL -> client
docker compose logs api worker | grep <request_id>
docker compose exec redis redis-cli XRANGE reservation_requests - + COUNT 1
docker compose exec postgres psql -U fanfest -c "select * from reservations"
```

## Data loaded by `db/init/02_seed.sql` (runs on first start of an empty volume)
```
 id | name                                           | campus       | capacity | confirmed_count
----+------------------------------------------------+--------------+----------+----------------
  1 | San Francisco 49ers Fan Watch Party            | North Campus |       49 |               0
  2 | Miami Heat Fan Watch Party                     | South Campus |       30 |               0
  3 | WWE History Night: Ric Flair Career Discussion | North Campus |       16 |               0
  4 | TEST FIXTURE: Concurrency Lab (capacity 5)     | Test Lab     |        5 |               0
  5 | TEST FIXTURE: Outage Lab (capacity 10)         | Test Lab     |       10 |               0
attendees: 24 fictional students, S10001 .. S10024
```
(Events and people are fictional; see README disclaimer.)

## Evidence captured from a real run (PostgreSQL 16 + Redis, API and worker as separate processes)

**1. Client view** (`tools.py trace`): the client gets PENDING first, then retrieves the final result.
```
request_id=300eef87-118a-474b-8a27-2d0478b00998
[     9 ms] POST /api/reservations -> HTTP 202 status=PENDING reservation_id=cb565d15-0c4d-443e-a7d1-391db6f0e6e0
[    61 ms] GET  /api/reservations/{id} -> status=CONFIRMED reason=None
```

**2. API log** (validated, stored `PENDING`, then enqueued, in that order)
```
api request_id=300eef87-… received student=S10024 event=2 -> reservation_id=cb565d15-… status=PENDING
api request_id=300eef87-… reservation_id=cb565d15-… stored=PENDING enqueued duplicate=False
```

**3. Redis**: the message in the stream, and the consumer group having consumed and acknowledged it
```
XRANGE reservation_requests: 1796683576190-0
  v=1  reservation_id=cb565d15-…  request_id=300eef87-…  enqueued_at=2026-12-07T22:46:16.189734+00:00
XINFO GROUPS: name=processors consumers=1 pending=0 last-delivered-id=1796683576190-0 lag=0
```

**3b. Worker log**
```
worker request_id=300eef87-… reservation_id=cb565d15-… msg=1796683576190-0 decision=CONFIRMED
```

**4. PostgreSQL**: the authoritative record
```
id | cb565d15-0c4d-443e-a7d1-391db6f0e6e0   request_id | 300eef87-118a-474b-8a27-2d0478b00998
student_code | S10024   name | Miami Heat Fan Watch Party   status | CONFIRMED   reason | (null)
```

**5. Rejected input** leaves no trace: `{"student_code":"bad","event_id":0}` gives HTTP 422 with
`details:[{field:student_code,…},{field:event_id,…}]`, and no row is created.

**Regression run on the same build:** `demo` (9/9 checks PASS: duplicates collapse, WWE ends 16 confirmed/8 rejected) and
`concurrency` (72 simultaneous requests, 5 seats, exactly 5 confirmed) passed on three consecutive clean databases.

> **Bug found by testing and fixed.** In the first concurrency run, a rare race returned HTTP 500: when two requests from
> the same attendee collided, the winning request could be rejected (event full) before the losing request looked it up, and
> the lookup only searched live rows. The lookup now returns the newest matching reservation whatever its status
> (`api/app/main.py`). Three clean concurrency runs followed with zero 500s. No data was ever corrupted; the failure was a
> crash in the API response path.
