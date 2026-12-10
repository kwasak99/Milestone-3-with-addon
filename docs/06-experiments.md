# 6. Experiments: concurrency, failure, recovery, queries, indexing, fragmentation

**How these were run.** `python scripts/experiments.py <e1|e2|e3|e4|e5|e6|e7|e9|all>` writes one log per experiment to
`docs/experiment-logs/` (starting state, prediction, procedure, actual result, evidence). The logs in this repository were
produced against **real PostgreSQL 16 and Redis, with the API and workers as separate processes**. Final result of the Milestone 2 experiments on the final code: all checks PASS (see `docs/experiment-logs/e*.log`); the Milestone 3 experiments are in `docs/07` to `docs/09`. Section "Failures and corrections" lists what failed on the way and how it was fixed and retested.

Test data: required events + 24 fictional attendees; events 4 and 5 are labelled `TEST FIXTURE`.

---
## E1. Concurrency control (log: `e1_concurrency.log`)
* **Starting state:** event 4 (capacity 5): `confirmed_count 0, remaining 5, no reservations`.
* **Prediction:** 5 CONFIRMED, 19 REJECTED (`EVENT_FULL`), counter 5, remaining 0, no 5xx.
* **Procedure:** 2 worker processes competing; 24 simultaneous `POST /api/reservations`, one per distinct attendee S10001..S10024.
* **Actual:** all 24 HTTP answers were `202 PENDING`. Final: `capacity 5, confirmed_count 5, remaining 0, confirmed_rows 5, rejected 19`.
  Outcomes: `CONFIRMED 5`, `REJECTED/EVENT_FULL 19`. Winners were S10013, S10001, S10002, S10014, S10005 (arrival order is not
  attendee order, which is expected under concurrency). Both workers took part (12 decisions each).
* **Backstop test:** `UPDATE events SET confirmed_count = capacity + 1` was refused with
  `violates check constraint "confirmed_within_capacity"` and the row was unchanged.
* **Mechanism and isolation.** The worker runs at PostgreSQL's default **READ COMMITTED** isolation and takes a row lock:
  `SELECT … FROM events WHERE id=… FOR UPDATE`. A second worker deciding for the same event blocks on that lock until the first
  commits, then re-reads the *newly committed* `confirmed_count` (READ COMMITTED returns the latest committed version of a locked row),
  so the last seat can be given out only once. Workers for different events do not block each other.
  I chose a pessimistic row lock over `SERIALIZABLE` because the contended resource is exactly one row; `SERIALIZABLE`
  would allow the same safety but needs retry code for serialization failures. The `CHECK` constraint is the independent last line of defense.

## E2. Duplicate handling (log: `e2_duplicates.log`)
* **Starting state:** event 5 (capacity 10) empty. **Prediction:** one row and one seat for S10001 however the request is repeated.
* **Procedure:** (A) the same `request_id` sent 6 times concurrently; (B) 6 *different* request ids for the same attendee and event, concurrently; (C) one more request after confirmation.
* **Actual:** (A) all six responses carried the same reservation id; exactly one was `duplicate=False` (the one that created it), five were
  `duplicate=True`. (B) all six mapped to that same reservation. (C) `HTTP 200, status=CONFIRMED, duplicate=True`.
  DB: one `CONFIRMED` row for S10001/event 5; `confirmed_count 1, remaining 9`.
* **Why:** same logical request = `UNIQUE(request_id)`; a different request for the same person and event = the partial unique index
  `(event_id, attendee_id) WHERE status IN ('PENDING','CONFIRMED')`. Both are enforced by PostgreSQL, so they hold even if two API
  processes race. Repeats that arrive while still `PENDING` also enqueue a message; the worker skips any row that is no longer `PENDING`
  (see E9).

## E3. Transaction failure (log: `e3_transaction_failure.log`)
* **Starting state:** event 5 empty. **Prediction:** with the fault injected after both UPDATEs and before COMMIT, PostgreSQL rolls everything
  back: reservation stays `PENDING`, counter stays 0; after 5 failed deliveries the request is rejected `PROCESSING_ERROR`, counter still 0.
* **Procedure:** worker started with `FAULT_RATE=1` and `CLAIM_IDLE_MS=1000`; one request; inspect the database while the worker is failing and after it gives up; then a healthy worker.
* **Actual:** mid-failure: `confirmed_count 0, remaining 10, pending 1`, reservation `PENDING`; the worker log shows repeated
  `injected fault before COMMIT` attempts; Redis showed the message still in the pending-entries list (never acknowledged).
  After the retry limit: `REJECTED / PROCESSING_ERROR`, `confirmed_count 0`. With a healthy worker the same attendee's retry was `CONFIRMED`, `confirmed_count 1`.
* **Transaction boundary:** one `with conn.transaction():` encloses lock reservation, lock event, `UPDATE events … confirmed_count+1`, and
  `UPDATE reservations … status`. These two writes describe the same fact (a seat was taken), so they commit or roll back together. The exception
  leaves the block, so psycopg issues `ROLLBACK`. The acknowledgment to Redis is outside the transaction and happens only after commit.
  The final `PROCESSING_ERROR` write is deliberately a *separate* small transaction touching only the reservation.

## E4. Invalid input (log: `e4_invalid_input.log`)
* **Starting state:** one confirmed reservation; fingerprint (md5 of all reservation rows + all counters) recorded. **Prediction:** 404/404/422s, fingerprint unchanged.
* **Actual:**

| Request | Response |
|---|---|
| unknown event 999 | `404 event_not_found` "No event with id 999." |
| unknown attendee S99999 | `404 attendee_not_found` |
| body `this is not json` | `422 validation_failed`, `details:[{field:"body", message:"JSON decode error"}]` |
| `{}` | `422`, details: `student_code` and `event_id` "Field required" |
| `{"student_code":123,"event_id":"abc"}` | `422`, "Input should be a valid string / integer" |
| `request_id:"nope"` | `422`, "Input should be a valid UUID" |
| `event_id:-4` | `422`, "Input should be greater than 0" |

  Fingerprint after = fingerprint before; a valid request afterwards still reached `CONFIRMED`. Validation and existence checks run before any INSERT.

## E5. Query processing (log: `e5_queries.log`)
**Q1, filter + join:** confirmed North Campus attendees.
```sql
SELECT a.student_code, a.full_name, e.name AS event, r.status
FROM reservations r JOIN attendees a ON a.id = r.attendee_id JOIN events e ON e.id = r.event_id
WHERE e.campus = 'North Campus' AND r.status = 'CONFIRMED' ORDER BY e.name, a.student_code LIMIT 8;
```
**Q2, aggregate report:** per-event confirmed/pending/rejected and percent full (`GROUP BY` + `FILTER`). Observed: 49ers 12/49 (24.5%),
Heat 10/30, WWE 16/16 (100%) with 8 rejected, Concurrency Lab 5/5 with 19 rejected, Outage Lab 1/10.
**Q3, combines campus fragments** (`UNION ALL` of the three fragments, then `GROUP BY campus`). Observed: North 2 events/65 seats/28 confirmed;
South 1/30/10; Test Lab 2/15/6.

**Relational algebra for Q1** (σ selection, π projection, ⋈ join):

```
π student_code, full_name, name, status (
    ( σ campus='North Campus'(Events)  ⋈ Events.id = Reservations.event_id  σ status='CONFIRMED'(Reservations) )
    ⋈ Reservations.attendee_id = Attendees.id   Attendees )
```
The two selections are applied before the joins (selection push-down) so fewer tuples are joined; the projection keeps only the four output attributes
(plus the sort keys). The observed plan (`EXPLAIN`, in the log) does exactly this shape: filter `status='CONFIRMED'` on a scan of `reservations`,
an index lookup on `events_pkey` with the campus filter, then an index lookup on `attendees_pkey`, with a nested-loop join. On 5 events and a few
dozen reservations a sequential scan is the cheapest access path, so no secondary index is used here.

## E6. Index evaluation (log: `e6_index.log`)
* **Dataset (separate database `fanfest_scale`, generated fictional data):** 20,000 attendees, 100 events, **400,000 reservations** (table 38 MB).
* **Query:** the "all reservations for one student" lookup behind the status page:
  `… FROM reservations r JOIN attendees a ON a.id=r.attendee_id JOIN events e ON e.id=r.event_id WHERE a.student_code='S25000'`.
* **Prediction:** no existing index leads with `attendee_id` (the partial unique index leads with `event_id`), so PostgreSQL must scan every reservation; an index on `reservations(attendee_id)` should turn this into an index lookup and cut the time by well over 10x.
* **Before:** `Parallel Seq Scan on reservations` (133,333 rows per worker, 3 processes), hash join with the attendee row; `Buffers: shared hit=4967`; **Execution Time 68.09 ms**.
* **Change:** `CREATE INDEX reservations_attendee_idx ON reservations (attendee_id); ANALYZE reservations;` (index size 3,056 kB).
* **After:** `Bitmap Index Scan on reservations_attendee_idx` feeding a `Bitmap Heap Scan`, 20 matching rows; `Buffers: shared hit=66`; **Execution Time 0.22 ms (about 300x faster)**.
* **Explanation:** the student has 20 of 400,000 rows (0.005%), so the index is highly selective; the planner chose it and reads about 75x fewer buffers.
  Caveats: each figure is a single warm-cache run (second execution), not an average; at the real 24-attendee scale this index is unnecessary and the planner
  would ignore it (see E5's plan); the cost of the index is 3 MB and extra work on every reservation INSERT/UPDATE, which is acceptable for a read-heavy status page.

## E7. Horizontal fragmentation by campus (log: `e7_fragmentation.log`, SQL: `db/experiments/fragmentation.sql`)
**Design.** Event records are split by the predicate `campus = k` into `frag.events_north`, `frag.events_south`, `frag.events_testlab`
(`CHECK (campus = …)` constraints are the fragment predicates). A catalog `frag.catalog(campus, fragment_name, host)` records allocation, view `frag.events_all`
is the reconstruction (`UNION ALL`), and `frag.fragment_of(campus)` resolves a campus to its fragment.
* **Disjoint:** ids appearing in more than one fragment = **0**.
* **Complete:** base `events` = 5 rows, fragments total = 5 rows (North 2, South 1, Test Lab 2).
* **Reconstructable:** `events EXCEPT frag.events_all` = 0 rows and `frag.events_all EXCEPT events` = 0 rows.
* **Campus-specific query:** `SELECT … FROM frag.events_north` reads only that fragment (plan: one `Seq Scan on events_north`). **Cross-campus query:** Q3 reads all three.
* **Predicate enforcement:** inserting a North Campus row into the South fragment failed with `violates check constraint "fragment_predicate"`.
* **Honest scope:** this is **local logical fragmentation inside one PostgreSQL instance**. The fragments are copies built from `events` for the experiment; the live reservation path still uses `public.events` (so the seat-counter lock in E1 is unaffected).
  Re-running the SQL rebuilds the fragments from current data.

## E8. Allocation and localization
* **Where fragments reside here:** all three in schema `frag` of the one PostgreSQL container (local logical fragmentation). The catalog's `host` column shows the *intended* allocation: North Campus and Test Lab on site A, South Campus on site B.
* **How a request finds its fragment:** the request names an `event_id`. A small global directory (`event_id → campus`, tiny and rarely changing, cacheable in the API) gives the campus; the catalog gives the fragment and host. A request that includes the campus can skip the directory lookup.
* **If allocated to separate hosts:** run one PostgreSQL per site. Keep each event's *reservations* with its event (derived fragmentation by `event_id`), so the seat decision, the counter, and the one-seat-per-attendee index are all inside one database and one ACID transaction, with **no distributed transaction**. Replicate the small `attendees` reference table to every site (a foreign key cannot span hosts, so it becomes a replicated lookup that is kept in sync), and keep `request_id` uniqueness per site by routing the same request to the same site. Give each site its own Redis stream and workers (or tag messages with the site). Cross-campus reports become scatter-gather: query each site, then merge (`UNION ALL` in application code or via `postgres_fdw`). Costs: cross-site reports are slower, moving an event between campuses is a data migration, and each site needs its own replication and backups.

## E9. Recovery (log: `e9_recovery.log`)
* **Starting state:** event 5 empty, worker stopped.
* **Predictions and actual results:**
  * (a) *Worker down:* 12 requests all answered `202 PENDING`. After 5 s the DB showed `pending 12, confirmed_count 0`; Redis showed the stream group with **lag 12** (12 messages waiting, none lost). **Pass.**
  * (b) *Worker restarted:* backlog drained: `confirmed_count 10, confirmed_rows 10, rejected 2` (capacity 10). **Pass.**
  * (c) *Re-delivery after processing:* I added a second message for an already-confirmed reservation with `XADD`. The worker logged `decision=skipped`; `updated_at` and the counter were unchanged. **Pass.**
  * (d) *Crash between commit and acknowledgment* (`CRASH_BEFORE_ACK=1`, a one-shot test hook): the log shows `decision=CONFIRMED` then `TEST HOOK: simulating crash after COMMIT and before XACK`. The DB already held `CONFIRMED, confirmed_count 1`, but Redis still listed the message as **pending**. After the worker restarted, the message was redelivered (`XAUTOCLAIM` after the idle time), logged `decision=skipped`, was acknowledged (pending 0), and `confirmed_count` was still **1**. **Pass.**
* **Commit vs acknowledgment:** order is *commit first, then `XACK`*. A crash after commit but before ack causes a harmless redelivery (d), because processing is idempotent. The reverse order (ack first) could lose work: a crash after ack but before commit would remove the message while the seat was never recorded; the sweeper would eventually re-queue the stale `PENDING` row, but only after a delay. So delivery is *at-least-once* and the effect is *exactly-once*.

---
## Failures and corrections (nothing below was hidden)
1. **E1 first attempt failed.** All 24 requests stayed `PENDING`. Cause: my local test harness started the workers with a Python interpreter that lacked the packages, so both workers crashed on import (`ModuleNotFoundError: psycopg`). It was not a defect in the project (the Docker image installs the packages). The failure still confirmed the safety rules: every request was answered `202 PENDING`, none became `CONFIRMED`, no seat was consumed, and the backstop test still passed. **Correction:** harness option `WORKER_PYTHON`. **Retest:** E1 passed (5 confirmed/19 rejected).
2. **E2 and E9 reported FAIL on correct data.** The evidence tables were right, but my pass/fail checks matched against formatted table text. **Correction:** numeric checks via a `val()` helper. **Retest:** both pass.
3. **E4 weakness in the system.** For a non-JSON body the error's `field` was `"0"`, which is not useful. **Correction:** `field` is now `"body"` for body-level errors (`api/app/main.py`). **Retest:** E4 passes and shows `"field":"body"`.
4. **Real race found in the previous step (concurrency test).** Two colliding requests from one attendee could make the API return HTTP 500 when the first request had already been rejected before the second looked it up. Fixed (lookup now returns the newest matching reservation regardless of status) and retested three times with no 500s.
5. **Limits of this evidence.** Single warm-cache timings in E6; fragmentation is a local logical demonstration with copied data; no experiment covers loss of the host machine.
