# Venue changes and background notifications (add-on)

Event used for every experiment: **Miami Heat Fan Watch Party** (event id 2). Fictional attendees only.

## 1. What was added
| Piece | Where |
|---|---|
| Tables `venue_changes`, `notification_tasks`, `delivery_log`; `events.venue`, `events.venue_version` | `db/init/03_venue_changes.sql` |
| Organizer request `POST /api/organizer/events/{id}/venue` body `{new_venue, change_id?}` | `api/app/main.py` |
| Status: `GET /api/organizer/notifications/status[?change_id=]`, `GET /api/organizer/venue-changes[?event_id=]` | `api/app/main.py` |
| Attendee-facing notices: `GET /api/notifications?student_code=` (each has `is_latest`) | `api/app/main.py` |
| Separate **notifier** process/container (Redis Stream `venue_notifications`, group `notifiers`) | `notifier/`, service `notifier` in `docker-compose.yml` |
| Client: event card shows the current venue + "changed (vN)"; "Venue notices" panel marks old notices "Older notice: superseded" | `api/static/index.html` |
| Experiments N01-N07 | `scripts/venue_experiments.py` -> `docs/experiment-logs/n0*.log` |

Run: `docker compose up -d`, then `python scripts/venue_experiments.py all`.
The simulated "provider" is the `delivery_log` table. No email/SMS is sent.
Test hooks (env vars on the notifier only): `CRASH_BEFORE_ACK`, `FAIL_CODES`, `DELIVER_DELAY_MS`, `CLAIM_IDLE_MS`.
The reservation processor was **stopped** during the experiments so reservation statuses cannot change.

## 2. Design explanation

**How are the change, recipients, Redis work and delivery records connected?**
One PostgreSQL transaction (event row locked `FOR UPDATE`) does four things: inserts a `venue_changes` row (`change_id`, per-event `version`, previous and new venue), updates `events.venue/venue_version`, and inserts one `notification_tasks` row per attendee whose reservation is `CONFIRMED` at that moment (this is the preserved recipient set; `recipient_count` is stored too). After commit the API `XADD`s one message per task (`task_id, change_id, attendee_id, venue_version`) to Redis. The notifier reads a message, looks the task up by `task_id`, and writes a `delivery_log` row carrying `change_id` + `attendee_id`. So: change -> tasks (recipients) -> stream messages (by task_id) -> delivery rows (by change_id + attendee_id).

**What prevents duplicate successful delivery records?** Three layers: (1) `UNIQUE(change_id, attendee_id)` on `notification_tasks` gives one task per attendee per change; (2) the notifier locks the task row (`FOR UPDATE`) and skips it if already `DELIVERED`, so two competing notifiers cannot both deliver it; (3) a partial unique index `one_success_per_change_attendee ON delivery_log(change_id, attendee_id) WHERE outcome='SUCCESS'` is a database-level backstop (N03 shows a manual second insert being rejected). The delivery row and the task status change commit in the same transaction.

**Venue saved but publishing to Redis fails?** The change and its tasks are already committed, so the change is never lost. The API returns 202 with `published_to_queue` and `unpublished_recoverable`. Tasks that never reached Redis have `last_published_at IS NULL`. The notifier runs a sweeper every 5 s that re-publishes `PENDING` tasks that were never published or were last published more than 15 s ago (this also covers Redis losing its data). Duplicate stream messages are harmless because delivery is idempotent. Tested in N06. **Limitation:** recovery depends on the notifier (or another sweeper) running; if it is down nothing is delivered until it returns. A crash of the API between commit and `XADD` is covered by the same sweeper.

**When is a task acknowledged?** Only after the delivery row and task status have committed (`XACK` is the last step). If the process stops before `XACK`, the message stays in the group's pending list; on restart `XAUTOCLAIM` takes over messages idle longer than `CLAIM_IDLE_MS`, the task is found already `DELIVERED`, counted in `duplicate_skips`, and then acknowledged (N05). Messages never read stay in the stream and are read normally. A failed simulated delivery is left unacknowledged and retried up to 3 times, then the task is marked `FAILED` (N07).

**Older vs latest notification?** Each change has a per-event, strictly increasing `version` and a unique `change_id`; tasks, messages and delivery rows carry both. `delivery_log.latest_at_delivery` records whether it was the newest version when sent, and `/api/notifications` computes `is_latest = (venue_version == events.venue_version)` at read time, so the client shows a v1 notice as "Older notice: superseded" once v2 exists. Idempotency is keyed on `change_id`, not on event + attendee, so the second change is never suppressed (N04).

**Why is a delivery record not exactly-once delivery with a real provider?** Our "provider" is a table written in the same database transaction as the bookkeeping, which is why exactly-once is achievable here. A real email/SMS provider is a separate system: if the worker calls it and crashes before committing the record, the retry will call it again and the person may get two messages; if the provider accepted the message but the response was lost, we cannot know. Even a recorded success only says the provider accepted it, not that anyone read it. Real exactly-once would need provider-side idempotency keys (and still would not prove reading).

**What the implementation guarantees, and the gaps.**
- Guaranteed: a venue change, its version and its recipient set are committed atomically; at most one SUCCESS delivery record per (change, attendee); tasks are not lost if the notifier is down, restarts, or crashes before `XACK`, or if Redis is down/empty at publish time (given the sweeper runs); the organizer request does not wait for deliveries.
- Not guaranteed / gaps: PostgreSQL and Redis do **not** update atomically (the outbox + sweeper gives at-least-once publishing, not atomic publishing); delivery to a real provider would be at-least-once; Redis `appendfsync everysec` can lose about a second of messages, which the sweeper repairs; concurrent enrollment/cancellation during recipient selection is out of scope (recipients are a snapshot at commit time); an organizer who sends two *different* requests with no `change_id` produces two changes (only a retry with the same `change_id` is de-duplicated); the `FAILED` state is terminal, with no automatic re-drive or alerting; the notifier's `deliver` runs one transaction per message (fine at this scale, not tuned for large volumes).

## 3. Experiments (all PASS; full evidence in `docs/experiment-logs/`)
Starting state for every experiment (printed at the top of each log): Miami venue "Student Center Room 101" v0; confirmed S10001-S10008; S10009 REJECTED (row inserted directly, event not actually full); S10010 PENDING (processor stopped); S10011+ no reservation; 0 changes/tasks/deliveries; empty stream. IDs below are from the final run.

| ID | Prediction | Procedure (exact) | Actual result | Identifiers | Evidence |
|---|---|---|---|---|---|
| N01 | 202 returned before deliveries finish; venue v1 shown; 8 tasks, 8 SUCCESS rows, S10009/S10010/S10011 excluded | notifier running with 400 ms simulated delay; POST venue change to "Student Center Room 204"; GET /api/events; poll; query | HTTP 202 in 9 ms with 8 tasks still PENDING; `/api/events` showed Room 204 v1; 8 DELIVERED, 8 SUCCESS rows for 8 distinct attendees; recipient set == confirmed set; 0 rows for the 3 excluded codes | change `024b89e8-0693-49f6-b725-d28d1f990379` | `n01_change_while_running.log` |
| N02 | change recorded with notifier down; 8 PENDING + 8 queued, 0 delivered; all delivered after restart | notifier stopped; POST change; query tables, status endpoint, XLEN; start notifier; poll | accepted 202; venue v1 visible; 8 PENDING, 0 delivery rows, stream length 8; after restart 8 DELIVERED, 8 SUCCESS rows | change `815ad8b3-3946-4940-a0e1-4e2baf5b597c` | `n02_notifier_down.log` |
| N03 | 34 replayed messages create no new SUCCESS rows | two notifiers; deliver 8; XADD identical messages (all 8 tasks x3, one task x10 more = 34); wait; compare | SUCCESS rows 8 before and 8 after; `duplicate_skips` total 34; XPENDING 0; manual second SUCCESS insert rejected by `one_success_per_change_attendee` | change `261ae666-ed50-4c12-8d72-597eade9d32e` | `n03_repeated_task.log` |
| N04 | v2 has new id/version, 8 new deliveries, v1 notices flagged older | change to Room 204 (v1), deliver; change to "Student Center Room 310" (v2), deliver; GET /api/notifications?student_code=S10001; retry v2 with its change_id | v1 `1812469a-ffea-4509-ac55-e7f424752c05`, v2 `2ce113a6-fd8c-4436-a593-326d4e46abb0`; 8 SUCCESS rows each (16 total, 2 per attendee); S10001 sees v2 `is_latest=true`, v1 `false`; event shows Room 310 v2; retry returned 200 duplicate, still 2 changes / 16 tasks | as listed | `n04_second_change.log` |
| N05 | worker dies after recording a delivery, before XACK; no loss, no duplicate | notifier with `CRASH_BEFORE_ACK=1`; POST change; wait for exit; inspect DB + `XPENDING`; restart without hook; inspect | died after 1st delivery: 1 SUCCESS row, 7 PENDING tasks, 1 message pending-unacked; after restart 8 SUCCESS rows, S10001's message logged `result=duplicate` (`duplicate_skips`=1), XPENDING 0 | change `77c06be5-092d-4fb8-85e9-4ac38fa5a968` | `n05_crash_before_ack.log` |
| N06 (extra) | change saved while Redis is down; sweeper delivers later | stop Redis; POST change; query; start Redis; wait | 202 with `published_to_queue=0`, 8 tasks PENDING and never published; after Redis returned, sweeper published and 8 delivered once | change `e9f7a422-1f08-4e3b-8e75-df0ab265ec88` | `n06_redis_down_at_publish.log` |
| N07 (extra) | permanent failure is visible and does not block others | notifier with `FAIL_CODES=S10003` | 7 DELIVERED, S10003 FAILED after 3 attempts, 0 SUCCESS rows for it; status endpoints show it | change `6371959e-41f8-4fa8-80ba-76dcc4fd395c` | `n07_failed_deliveries.log` |

All identifiers above are from the final run; each `.log` file contains the full prediction, procedure, outputs and PASS/FAIL checks.
