# 7. Heterogeneous integration, persistence, and replication

Evidence logs: `docs/experiment-logs/p1_persistence.log`, `p2_replication.log`. Driver: `scripts/final_experiments.py`.

## 7.1 PostgreSQL and Redis: actual roles and differences
| | **PostgreSQL 16** | **Redis 7** |
|---|---|---|
| **Role in this system** | Source of truth: events, attendees, reservations, seat counters, all business rules | Transport only: Stream `reservation_requests` + consumer group `processors` carrying `{reservation_id, request_id, v, enqueued_at}`; one test-hook key `hook:crash_before_ack` |
| **Data model** | Relational: tables, keys, foreign keys, CHECK, partial unique index | NoSQL: append-only **Stream** of field/value entries, consumer group with a **pending-entries list (PEL)**; no schema, no joins |
| **Operations** | SQL: `INSERT … ON CONFLICT`, `SELECT … FOR UPDATE`, `UPDATE`, aggregates | `XADD`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`, `XPENDING`, `XINFO` |
| **Consistency** | ACID transactions; constraints enforced at commit; row locks serialise seat decisions | Single-threaded command execution: each command is atomic, but there are no multi-statement rollbacks across keys and no constraints. Delivery is **at-least-once** |
| **Durability / recovery** | WAL: committed rows survive crash and restart (test: confirmed records identical after restart) | AOF (`appendonly yes`, `appendfsync everysec`) replays commands on start; up to ~1 s of acknowledged writes can be lost on an OS crash or power loss. Group state and PEL are persisted too (test: 3 waiting messages survived) |
| **Authority** | Wins every disagreement | Never authoritative |

### Integration problems and strategy
**Problems:** (1) the two systems have *no shared transaction*: a SQL `COMMIT` cannot also make an `XADD` or `XACK` atomic, and Redis cannot roll back with PostgreSQL. (2) different data models and identifiers (rows keyed by UUID vs stream ids). (3) different durability and failure modes. (4) so they can disagree after a crash.

**Why a local SQL transaction does not cover both:** a PostgreSQL transaction only controls PostgreSQL. If the API inserts a row and then fails to `XADD`, or the worker commits and dies before `XACK`, no coordinator exists to undo or complete the other half. I did **not** implement two-phase commit or any distributed transaction coordinator.

**Strategy (each piece has evidence):**
1. **Write PostgreSQL first, then publish** (outbox idea): the request is durable as `PENDING` before it is queued. If publishing fails the API says `503 NOT confirmed` (`screenshots/*-5-unavailable-queue-down.png`).
2. **Messages carry only ids;** the worker re-reads PostgreSQL and acts only on a row still `PENDING`. A message is never trusted for a decision.
3. **Idempotent consumer, ack after commit:** redelivery is harmless (`e9_recovery.log` c and d; `p3_incident.log`).
4. **Sweeper:** the worker re-queues rows that stay `PENDING` for more than 20 s (every 10 s).
5. **Integrity report:** `GET /api/report` compares counters with actual rows.

### How conflicting or incomplete information is reconciled
| Situation | PostgreSQL says | Redis says | Resolution | Evidence |
|---|---|---|---|---|
| Request stored, message lost or Redis emptied | `PENDING` | nothing | sweeper re-queues after 20 s, worker decides | `p1`: FLUSHALL case, CONFIRMED 24 s after worker start |
| Redis down at submit | `PENDING` | unreachable | API replies 503 "NOT confirmed"; sweeper later | screenshots 5; `tools.py outage` |
| Worker committed, died before ack | `CONFIRMED` | message pending | redelivered, skipped, acked | `e9` d, `p3` |
| Duplicate / replayed message | already decided | message again | skipped (status is not `PENDING`) | `e9` c |
| Message for a row that no longer exists | no row | message | skipped | worker `process()` |
| Counter vs rows | counter and rows could diverge (bug, manual edit) | n/a | `/api/report` flags `consistent=false`; CHECK stops oversell | `e1` backstop |

## 7.2 Persistence tests (log: `p1_persistence.log`, 18 checks, all PASS)
Starting state: 38 confirmed reservations from the demo (all events).
* **Restart API, processor, PostgreSQL, Redis (graceful), one after another:** after each, the system was healthy again and the confirmed list and the fingerprint of all reservations and counters were **identical**. After the PostgreSQL restart the first three API calls returned HTTP 200 (the connection pool recovered without a visible error).
* **Redis restart with waiting work (configuration: AOF on, fsync every second):** 3 requests were queued with no worker; stream length (50), consumer group, and the 3 unread messages were identical before and after the restart; the restarted worker then decided all three.
* **Redis hard kill (`SIGKILL`) right after a request was accepted:** in the final log the stream length was 51 before and 51 after the kill and restart (**message retained**) and the request completed normally. **This step did not give the same answer every time.** Over about five full runs of the experiment, it retained the message in most runs, but I also saw one run where the stream came back one entry short and one run where it came back empty (0 entries). I had not yet added the explicit before/after logging for those two runs, I did not capture Redis's log for them, and I could not reproduce them in 13 further trials (5 stand-alone Redis trials and 8 through the real request path; all retained). So I cannot give their cause. They are consistent with the documented limits of `appendfsync everysec` (recent writes are not guaranteed), but I did not prove that. What the runs do show is the important part: **every run completed the request**, because PostgreSQL held the `PENDING` row and the sweeper re-queued it.
* **Simulated total Redis loss (`FLUSHALL`):** stream length 0 while PostgreSQL said `PENDING`; once a worker ran, the sweeper re-queued the row and it became `CONFIRMED` (24 s).

**What survives under this configuration:** all PostgreSQL data (committed); Redis stream, consumer group and unread/pending messages across a graceful restart (always, in every run). After a hard kill, Redis usually keeps them, but that is **not guaranteed**.
**Remaining risks:** (1) after a hard kill, an OS crash or a power failure, recent Redis writes (about one second under `everysec`, possibly more in odd cases such as the two runs above) may be lost. Recovery relies on the sweeper, so a lost message delays a request by roughly 20 to 30 s but cannot lose it. I did not reproduce a power failure. (2) Loss of the laptop, disk, or Docker volume loses *everything*, including PostgreSQL; there is no backup. (3) The worker's reclaim and sweep timers add seconds of delay after failures. (4) PostgreSQL itself is a single instance (a single point of failure).

## 7.3 Bounded replication experiment (log: `p2_replication.log`, all PASS)
Temporary Redis primary + one asynchronous replica, labelled test data only (`REPL_TEST:*`), separate from the application's Redis. Docker: `docker-compose.replication.yml` (project `fanfest-repl`); development run: two local instances on ports 6390/6391.

| Step | Observation |
|---|---|
| Link up, write 3 keys + 1 stream entry | visible on the replica **3 ms** later; offsets equal (442 = 442) |
| Interrupt the replication connection (set a password on the primary, kill the replica's connection; the replica cannot re-authenticate) | replica `master_link_status=down`, primary still up |
| Write 3 keys + 1 stream entry to the primary during the interruption | `WAIT 1 500` returned **0** (no replica acknowledged); replica was **398 bytes behind** (840 vs 442) |
| Read from the replica | **stale read**: `after_partition:1` is `(nil)` on the replica, present on the primary; stream length 2 on primary vs 1 on replica; the replica kept serving without any error |
| Kill the primary | replica stays readable with the *old* data only; no automatic failover (none configured) |
| Manually promote the replica (`REPLICAOF NO ONE`) | the recent writes do not exist on the new primary: **lost from the surviving copy** |
| Old primary restarted | its AOF file still held the recent writes (**persistence kept what replication did not**) |
| Old primary rejoined as replica of the promoted node | after the resync the recent writes were **gone**: replication overwrote the only remaining copy |

**Lag, stale reads, loss of recent writes.** Redis replication is asynchronous: the primary acknowledges a write before any replica has it. Replication **lag** is the unreplicated tail (here 398 bytes), normally milliseconds and unbounded during a partition. A replica answers reads from whatever it has, so reads can be **stale** without any error. If the primary is lost, writes in that tail are lost from the replica's point of view. `WAIT` lets a writer learn how many replicas acknowledged, but it does not make Redis synchronous or roll anything back. For this application the effect would be only a delay: lost messages are recovered from PostgreSQL by the sweeper.

*Honest notes:* the first run of this experiment failed one check because my script wrote data and cut the link about 130 ms after the replica first reported "up", before the initial full sync had delivered anything (the primary delays the first sync by default). I did not investigate why `WAIT` reported 1 in that run. The script now waits for a sentinel key to appear on the replica before the experiment starts, and the rerun passed. Replication is **not** enabled for the application's own Redis.

## 7.4 Replication limits
* **Replication is not backup.** A replica copies *mistakes* too: a bad `FLUSHALL` or corrupted write, or an application bug, is replicated within milliseconds. A backup is an independent, point-in-time copy kept elsewhere that lets you go back. (The old primary's data was *overwritten* by replication in 7.3.)
* **Replication is not persistence.** Persistence (AOF/RDB, PostgreSQL's WAL) lets one node restart with its own data. A replica held only in memory (our replica ran `appendonly no`) disappears with its process.
* **Replicating Redis does not replicate PostgreSQL.** They are separate systems with separate logs and no connection. Seat decisions live in PostgreSQL, so a Redis replica protects only the queue. PostgreSQL would need its own mechanism (streaming replication, backups with WAL archiving); none is configured here.
* **A second container on the same host gives no host protection.** If the laptop is lost, powered off, stolen, or its disk fails, every container and every Docker volume on it goes with it. Containers isolate processes, not hardware; real protection needs a replica or backup on a *different* machine (and ideally a different failure domain).
