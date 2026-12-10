# 8. Incident investigation: Ric Flair processing interruption

*Incident:* the processor stops after PostgreSQL records the reservation (COMMIT) but before the Redis message is acknowledged.
Log: `docs/experiment-logs/p3_incident.log`. Code: `scripts/final_experiments.py` (`incident`), `worker/worker.py`.
Target event: the Outage Lab test fixture (id 5, capacity 10). The "WWE History Night: Ric Flair" event is the scenario's *name*; the mechanism is identical for any event.

## Safe reproduction
The worker has a **one-shot test hook**: with `CRASH_BEFORE_ACK=1` it terminates itself (`os._exit(1)`) once, right after `COMMIT` and before `XACK`. The one-shot is guarded by a Redis key (`hook:crash_before_ack`, set with `NX`) so a restarted worker does not crash again. The hook is off by default and only touches test data.

## Request timeline (one `request_id` across all components, from `p3_incident.log`)
| Time | Component | Event |
|---|---|---|
| +0 ms | PostgreSQL | row inserted, `status=PENDING` (API's transaction) |
| +2 ms | API log | `request_id=… received …` then `stored=PENDING enqueued` |
| +2 ms | Redis | stream entry created (`XADD`, id `1796844347484-0`) |
| +4 ms | PostgreSQL | **row COMMITTED `status=CONFIRMED`** (worker's transaction) |
| +12 ms | Worker log | `decision=CONFIRMED`, then `TEST HOOK: simulating crash after COMMIT and before XACK` (process gone) |
| +26 ms | API log | the client **repeats** the request with a *new* `request_id`: `status=CONFIRMED` (200, `duplicate=true`) |
| +1281 ms | Worker log | restarted worker re-claims the unacknowledged message: `decision=skipped` (then acknowledged) |

Evidence at the moment of the crash (before the restart): the client's `GET` returned `CONFIRMED`; the repeated request returned `HTTP 200, same reservation id, duplicate=True`; `XPENDING` showed **1 message delivered to the dead consumer and not acknowledged**; PostgreSQL showed `confirmed_count 1, confirmed_rows 1, remaining 9`.

## Failure boundary
The boundary is **the PostgreSQL COMMIT**. Everything before it (rows locked, counter incremented) is rolled back if the worker dies (see E3). Everything after it is already durable. The crash sits *after* the boundary, so the only thing left incomplete is the acknowledgment, which lives in Redis, a different system that a PostgreSQL commit cannot include (see `docs/07` 7.1).

## What the original design already prevented
* **No lost or double seat:** the redelivered message hits a row that is no longer `PENDING`, is skipped, and is acknowledged. `confirmed_count` equals confirmed rows after every cycle (3 of 3).
* **The client's repeat does not take a second seat:** the unique index/`request_id` return the existing reservation.
* **Redelivery delay:** the message is reclaimed only after `CLAIM_IDLE_MS` (15 s by default; 1 s in the experiment). Until then the *client already sees the right answer* (it reads PostgreSQL), so the delay is invisible to users.

## What the investigation found (the defect)
Looking at Redis after repeated crashes I found residue the first design never cleaned up. Every worker process registers a **consumer** record in the group, named `hostname-pid`. A crashed or replaced worker leaves its record behind, forever, even with nothing pending. Three crash/restart cycles (my harness starts two workers per cycle) left **6 registered consumers for one logical worker** (5 dead). Under Docker the name stays the same across a plain container restart (the hostname and the process id are the same), but it changes whenever a container is recreated or scaled (`--force-recreate`, `--scale`, `up --build`), so the records accumulate over the life of a deployment and clutter `XINFO` output, making real problems harder to see. No data was affected.

## Correction and justification
`prune_consumers()` in `worker/worker.py` runs with the sweeper (every 10 s) and deletes consumers that are **not this process, have `pending == 0`, and have been idle longer than `PRUNE_IDLE_MS`** (default 60,000 ms; `0` disables it and reproduces the original behavior). Justification: a consumer with pending work is never removed (its messages must still be reclaimed), a live worker polls every 2 s so it is never idle for a minute, and removal uses `XGROUP DELCONSUMER`, which does not touch stream data.

## Retest and comparison (same procedure, only `PRUNE_IDLE_MS` differs)
| | Original (`PRUNE_IDLE_MS=0`) | Corrected (`PRUNE_IDLE_MS=5000`, shortened for the test) |
|---|---|---|
| Seats counted after 3 crashes | 3 (correct) | 3 (correct) |
| Pending entries after recovery | 0 | 0 |
| Client sees `CONFIRMED` right after the crash | yes | yes |
| Registered consumers after 3 cycles | **6** (5 dead) | **1** (the live worker) |
| Log evidence | none | `pruned dead consumer vm-605 (idle 6828 ms)` and 4 similar lines |

All checks in `p3_incident.log` passed.

## Remaining limitations
* The guarantee is still **at-least-once**: a message can be processed twice; only the idempotent worker makes that safe.
* Redelivery waits for `CLAIM_IDLE_MS`; lowering it speeds recovery but risks double handling of a merely slow worker (still safe, but wasteful).
* A dead consumer that still has pending entries is not pruned until those entries are reclaimed (by design).
* The stream is never trimmed, so acknowledged messages accumulate in Redis (a memory-growth issue I observed but did not fix).
