# Campus Fan Fest: seat reservation prototype (CYB3023 final)

A web page, an API, a separate processing service, Redis and PostgreSQL, started with Docker Compose.

> All events, names and student IDs are **fictional instructional data**. The events are not real scheduled games, official team or
> WWE events, or an appearance by Ric Flair. No logos, media, live feeds or external data are used.

## 1. Prerequisites and versions
| Needed | Version / how to check | Notes |
|---|---|---|
| Docker Desktop (Windows/Mac) or Docker Engine + **Compose v2** | `docker --version`, `docker compose version` | Docker must be **running** before any command |
| Python (test scripts only) | 3.9 or newer: `python --version` (`python3` on Mac/Linux) | Scripts use only the standard library |
| Free port | **8000** | The only port published to your computer |
| Optional, screenshots only | `pip install playwright` then `playwright install chromium` | for `final_experiments.py shots` |

**Pinned versions** (all in the repository): container images `postgres:16-alpine`, `redis:7-alpine`, `python:3.12-slim`;
Python packages `fastapi==0.115.6`, `uvicorn==0.34.0`, `psycopg[binary,pool]==3.2.3`, `redis==5.2.1` (API) and `psycopg[binary]==3.2.3`, `redis==5.2.1` (worker).
No account, credit card or paid service is needed.

## 2. Setup (once)
1. **Extract the ZIP** (do not run anything from inside the zip file) and open a terminal in the folder that contains `docker-compose.yml`.
2. **Start Docker** (Docker Desktop: wait until it says *Engine running*). Check: `docker info` prints server details.
3. **Build the images** (downloads base images; a few minutes the first time):
```bash
docker compose build
```
No other configuration is required. Settings live in `docker-compose.yml`: database user/password `fanfest` / `fanfest_dev_only` (development only, fictional data);
worker/test-hook variables (defaults in brackets) `FAULT_RATE` [0], `CRASH_BEFORE_ACK` [0], `CLAIM_IDLE_MS` [15000], `PRUNE_IDLE_MS` [60000];
Redis persistence `--appendonly yes --appendfsync everysec` with volume `redisdata`; PostgreSQL data in volume `pgdata`.

### Label used in this README
**[DELETES DATA]** marks any command that permanently deletes development data (reservations, Redis queue contents, or whole volumes). Nothing without this label deletes data
unless the table in section 4 says so. There is no undo.

## 3. Start and verify
```bash
docker compose up -d                      # (add --build if you changed code)
docker compose ps                         # postgres, redis, api, worker: running / healthy (wait ~10 s)
curl http://localhost:8000/api/health     # {"postgres":"up","redis":"up"}   (or open the URL in a browser)
```
Open **http://localhost:8000** (API docs: `/docs`). Use a student ID **S10001 to S10024**, press *Reserve 1 seat*, and watch **Pending** become **Confirmed**.
On the very first start the schema and fictional data (3 required events, 2 test fixtures, 24 attendees) load automatically from `db/init/`; this happens only when the database volume is empty.
Watch the processor work: `docker compose logs -f api worker` (Ctrl+C stops watching, not the system).

## 4. Test commands
Use `python3` on Mac/Linux. The system must be running (section 3). For a clean, repeatable run, reset first (section 6, **[DELETES DATA]**).

| # | Command | Proves | Pass looks like |
|---|---|---|---|
| 1 | `python scripts/tools.py trace S10024` | one request client → API → Redis → worker → PostgreSQL → client | `HTTP 202 PENDING`, then `CONFIRMED` |
| 2 | `python scripts/tools.py demo` | invalid, duplicate, successful requests; event reaches capacity | all `PASS`; WWE **16 confirmed, 8 rejected** |
| 3 | `python scripts/tools.py concurrency` | 72 simultaneous requests for 5 seats | `confirmed == capacity (5/5)` |
| 4 | `python scripts/experiments.py all` | concurrency, duplicates, failure, invalid input, queries, index, fragmentation, recovery (logs in `docs/experiment-logs/e*.log`) | last line `FAILED CHECKS: none` |
| 5 | `python scripts/final_experiments.py persistence` | restart API, processor, PostgreSQL, Redis; what Redis keeps; reconciliation | `FAILED CHECKS: none` |
| 6 | `python scripts/final_experiments.py replication` | temporary Redis primary + replica (own compose project `fanfest-repl`) | `FAILED CHECKS: none` |
| 7 | `python scripts/final_experiments.py incident` | Ric Flair processing interruption; timeline; before/after correction | `FAILED CHECKS: none` |
| 8 | `python scripts/final_experiments.py shots` | desktop + mobile screenshots into `docs/screenshots/` (needs Playwright) | 14 PNG names printed |
| 9 | `python scripts/tools.py outage` then `python scripts/tools.py restart` | Docker-only outage and restart tests | all `PASS` |

Any line starting `FAIL` is a failure. Tests 4 to 9 stop, restart and recreate containers (several minutes in total).
After tests 4 to 9, restore the normal worker: `docker compose up -d --force-recreate --scale worker=1 worker`.
Worker crash-on-purpose test: `FAULT_RATE=0.5 docker compose up -d worker` (PowerShell: `$env:FAULT_RATE="0.5"; docker compose up -d worker`), run test 3, then restore the worker as above.

### Which test commands change or delete data
| Command | What it changes | Deletes data? |
|---|---|---|
| `tools.py trace`, `demo`, `concurrency` | **adds** reservations to the real and test events | no |
| `tools.py outage`, `restart` | adds reservations on test event 5; restarts containers (volumes kept) | no |
| `experiments.py` (e1, e2, e3, e4, e9) | **[DELETES DATA]** removes all reservations of the two **test-fixture events** (ids 4 and 5) and resets their seat counters before each experiment | **yes: test-fixture data only**; events 1 to 3 are not touched |
| `experiments.py` (e5, e7) | **[DELETES DATA]** drops and rebuilds the `frag` schema (disposable copies of the event rows; the real `events` table is untouched) | yes: the `frag` copies only |
| `experiments.py e6` | **[DELETES DATA]** drops and recreates the scratch database `fanfest_scale` (generated test data only) | yes: scratch database only |
| `final_experiments.py persistence`, `incident` | same test-fixture reset on event 5; `persistence` empties all of Redis once (`FLUSHALL`); `incident` deletes the Redis queue stream `reservation_requests` (PostgreSQL stays the source of truth) | **yes: test-fixture + Redis queue data** |
| `final_experiments.py shots` | **[DELETES DATA]** removes the Miami-event reservations of students S10020 to S10023 so the screenshots can be repeated | yes: 4 demo reservations |
| `final_experiments.py replication` | creates and then **[DELETES DATA]** removes its own temporary containers and volumes (project `fanfest-repl`); the application's Redis is untouched | yes: its own temporary data only |

## 5. Stop (keeps your data)
| Goal | Command | Data |
|---|---|---|
| Stop containers, keep them | `docker compose stop` (start again with `docker compose start`) | kept |
| Stop and remove containers | `docker compose down` (start again with `docker compose up -d`) | **kept** (volumes survive) |

## 6. Reset (read the label first)
> ### **[DELETES DATA] `docker compose down -v`**
> **Permanently deletes ALL development data for this project**: every reservation, the PostgreSQL volume `pgdata` and the Redis volume `redisdata`.
> The next `docker compose up -d` recreates the schema and reloads the fictional seed data. Use it when you want a clean, repeatable test run. It does not touch other Docker projects.

```bash
docker compose down -v          # [DELETES DATA] removes containers AND volumes
docker compose up --build -d    # recreate everything with fresh seed data
```
Smaller, separately labelled resets:

| Goal | Command | What is deleted |
|---|---|---|
| **[DELETES DATA]** remove the experiment scratch database | `docker compose exec postgres psql -U fanfest -d postgres -c "DROP DATABASE IF EXISTS fanfest_scale"` | generated scale-test data only |
| **[DELETES DATA]** empty the Redis queue only | `docker compose exec redis redis-cli FLUSHALL` | queued and pending messages. Reservations in PostgreSQL stay; requests still `PENDING` are re-queued by the worker's sweeper after about 20 to 30 s |
| Restart without deleting anything | `docker compose restart` | nothing |

## 7. Troubleshooting
| Symptom | Fix |
|---|---|
| `failed to connect to the docker API` / `dockerDesktopLinuxEngine` not found | Docker Desktop is not running: start it and wait for "Engine running" |
| `port is already allocated` (8000) | free the port, or change `"8000:8000"` in `docker-compose.yml` and `BASE` in `scripts/tools.py` |
| Page shows no events | `docker compose ps`; `docker compose logs api postgres`; wait 10 s after first start |
| Seed data missing | **[DELETES DATA]** `docker compose down -v && docker compose up --build -d` (init scripts run only on an empty volume; see section 6) |
| Tests print `FAIL` on re-run | not a fresh database: do the **[DELETES DATA]** reset in section 6 first |
| `python` not found | use `python3` (Mac/Linux) or `py` (Windows) |

## 8. Where things are
```
docker-compose.yml             postgres, redis, api, worker, volumes
docker-compose.replication.yml TEMPORARY Redis primary+replica for the replication experiment only
api/                           FastAPI service + client page (api/static/index.html)
worker/                        separate processing service (Redis Stream consumer)
db/init/                       schema + seed (3 required events, 2 test fixtures, 24 attendees)
db/experiments/                fragmentation and scale-test SQL
scripts/                       tools.py, experiments.py, final_experiments.py
docs/                          design, experiments, incident, checklist (below); experiment-logs/; screenshots/
```
**Documents:**
[1 Architecture](docs/01-architecture.md) · [2 Data model](docs/02-data-model.md) · [3 Message contract](docs/03-message-contract.md) ·
[4 First path](docs/04-first-path-demo.md) · [5 Decisions](docs/05-decision-log.md) · [6 Experiments (concurrency, failure, queries, index, fragmentation, recovery)](docs/06-experiments.md) ·
[7 Integration, persistence, replication](docs/07-integration-persistence-replication.md) · [8 Incident report](docs/08-incident-report.md) · [9 Syllabus checklist](docs/09-syllabus-checklist.md)

## 9. Summary of behavior and limits
1. The browser sends one request; the API validates it and stores it in PostgreSQL as `PENDING`, publishes its id to a Redis Stream, and replies `202`.
2. The worker locks the event row and, in one transaction, marks it `CONFIRMED` or `REJECTED`; it acknowledges the message only after the commit.
3. The page shows pending, confirmed, rejected, and unavailable states differently (`docs/screenshots/`).

Rules and where they are enforced are in `docs/02-data-model.md`. **Limits:** one host (container restarts do not protect against losing the machine); no login; no cancellations;
development-only passwords; API and worker share one database user; no PostgreSQL replication or backups; **no distributed transaction coordinator, no automatic failover,
no physically distributed fragments** were built; Redis can lose very recent writes after a hard failure (recovered from PostgreSQL by the sweeper).

## Venue changes and notifications
See docs/venue-change-notifications.md (design, API, experiments N01-N07). Notification service: notifier/ (service `notifier` in docker-compose.yml).
