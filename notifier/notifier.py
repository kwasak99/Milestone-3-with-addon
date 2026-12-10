"""Notification service: a separate process from the API and the reservation worker.
Consumes venue-change notification tasks from a Redis Stream and writes SIMULATED deliveries to the
delivery_log table. No real email/SMS is sent."""
import os, socket, time, logging
import psycopg, redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s notifier %(message)s")
log = logging.getLogger("notifier")
STREAM, GROUP = "venue_notifications", "notifiers"
CONSUMER = os.getenv("CONSUMER_NAME") or f"{socket.gethostname()}-{os.getpid()}"
CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "10000"))     # unacked this long = presumed abandoned, re-claimed
CRASH_BEFORE_ACK = os.getenv("CRASH_BEFORE_ACK", "0") == "1"  # TEST HOOK: die once after recording delivery, before XACK
FAIL_CODES = {c for c in os.getenv("FAIL_CODES", "").split(",") if c}  # TEST HOOK: these students' deliveries always fail
DELIVER_DELAY_MS = int(os.getenv("DELIVER_DELAY_MS", "0"))      # TEST HOOK: simulated slow provider
SWEEP_EVERY_S, REPUBLISH_AFTER_S = 5, 15
MAX_ATTEMPTS = 3


def deliver(conn, task_id):
    """Idempotent. Records the simulated delivery and the task state in ONE transaction.
    Returns 'delivered', 'duplicate' (already delivered) or 'failed'."""
    with conn.transaction():
        cur = conn.cursor()
        row = cur.execute("""SELECT t.status, t.change_id, t.attendee_id, a.student_code, v.event_id, v.version, v.new_venue,
                                    (SELECT venue_version FROM events WHERE id=v.event_id) AS current_version
                             FROM notification_tasks t JOIN venue_changes v USING (change_id) JOIN attendees a ON a.id=t.attendee_id
                             WHERE t.task_id=%s FOR UPDATE OF t""", (task_id,)).fetchone()
        if not row: return "unknown"
        status, change_id, att, code, ev, ver, venue, cur_ver = row
        if status in ("DELIVERED", "FAILED"):
            cur.execute("UPDATE notification_tasks SET duplicate_skips=duplicate_skips+1 WHERE task_id=%s", (task_id,))
            return "duplicate" if status == "DELIVERED" else "already_failed"
        cur.execute("UPDATE notification_tasks SET attempts=attempts+1 WHERE task_id=%s", (task_id,))
        if code in FAIL_CODES:          # simulated provider failure
            tries = cur.execute("SELECT attempts FROM notification_tasks WHERE task_id=%s", (task_id,)).fetchone()[0]
            cur.execute("INSERT INTO delivery_log (change_id, attendee_id, event_id, venue_version, new_venue, outcome, latest_at_delivery, error) "
                        "VALUES (%s,%s,%s,%s,%s,'FAILED',%s,'simulated provider failure')", (change_id, att, ev, ver, venue, ver == cur_ver))
            cur.execute("UPDATE notification_tasks SET last_error='simulated provider failure', status=%s WHERE task_id=%s",
                        ("FAILED" if tries >= MAX_ATTEMPTS else "PENDING", task_id))
            return "failed"
        # ON CONFLICT is the second line of defence behind the row lock + status check
        ins = cur.execute("""INSERT INTO delivery_log (change_id, attendee_id, event_id, venue_version, new_venue, outcome, latest_at_delivery)
                             VALUES (%s,%s,%s,%s,%s,'SUCCESS',%s) ON CONFLICT DO NOTHING RETURNING id""",
                          (change_id, att, ev, ver, venue, ver == cur_ver)).fetchone()
        cur.execute("UPDATE notification_tasks SET status='DELIVERED', delivered_at=now(), last_error=NULL WHERE task_id=%s", (task_id,))
        return "delivered" if ins else "duplicate"


def handle(conn, r, msg_id, f):
    task_id = f["task_id"]
    if DELIVER_DELAY_MS: time.sleep(DELIVER_DELAY_MS / 1000)
    result = deliver(conn, task_id)
    log.info("task_id=%s change_id=%s attendee_id=%s v%s msg=%s result=%s", task_id, f.get("change_id"), f.get("attendee_id"), f.get("venue_version"), msg_id, result)
    if CRASH_BEFORE_ACK and result == "delivered" and r.set("hook:notifier_crash_before_ack", "1", nx=True):
        log.error("TEST HOOK: simulating crash after recording delivery and before XACK")
        os._exit(1)
    if result == "failed":
        return          # leave unacked: re-claimed after CLAIM_IDLE_MS, retried up to MAX_ATTEMPTS
    r.xack(STREAM, GROUP, msg_id)    # ACK only after the delivery record is committed


def sweep(conn, r):
    """Recovery: (re)publish PENDING tasks that never reached Redis, or were published long ago and still not done
    (Redis lost them, or API failed to publish). Duplicate stream messages are harmless (idempotent delivery)."""
    rows = conn.execute("""SELECT t.task_id, t.change_id, t.attendee_id, v.version FROM notification_tasks t JOIN venue_changes v USING (change_id)
                           WHERE t.status='PENDING' AND (t.last_published_at IS NULL OR t.last_published_at < now() - make_interval(secs => %s))
                           LIMIT 500""", (REPUBLISH_AFTER_S,)).fetchall()
    for task_id, change_id, att, ver in rows:
        r.xadd(STREAM, {"v": "1", "task_id": str(task_id), "change_id": str(change_id), "attendee_id": str(att), "venue_version": str(ver)})
        conn.execute("UPDATE notification_tasks SET last_published_at=now() WHERE task_id=%s", (task_id,))
    if rows: log.info("sweeper re-published %d pending tasks", len(rows))


def main():
    conn = r = None
    last_sweep = 0
    while True:
        try:
            if conn is None or conn.closed: conn = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
            if r is None:
                r = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_timeout=10)
            try: r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
            except redis.ResponseError as e:
                if "BUSYGROUP" not in str(e): raise
            for msg_id, f in r.xautoclaim(STREAM, GROUP, CONSUMER, CLAIM_IDLE_MS, "0-0", count=50)[1]:
                if f: handle(conn, r, msg_id, f)        # recover work abandoned by a crashed consumer
            for _, msgs in r.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=50, block=1500) or []:
                for msg_id, f in msgs: handle(conn, r, msg_id, f)
            if time.time() - last_sweep > SWEEP_EVERY_S:
                sweep(conn, r); last_sweep = time.time()
        except (redis.RedisError, psycopg.OperationalError) as e:
            log.warning("dependency unavailable (%s); retrying", type(e).__name__)
            r = None if isinstance(e, redis.RedisError) else r
            time.sleep(2)

if __name__ == "__main__":
    main()
