"""Processing service. Consumes reservation ids from a Redis Stream (consumer group)
and decides CONFIRMED/REJECTED inside one PostgreSQL transaction."""
import os, random, socket, time, logging
import psycopg, redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s worker %(message)s")
log = logging.getLogger("worker")
STREAM, GROUP = "reservation_requests", "processors"
CONSUMER = os.getenv("CONSUMER_NAME") or f"{socket.gethostname()}-{os.getpid()}"
CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "15000"))   # unacknowledged this long = presumed abandoned
PRUNE_IDLE_MS = int(os.getenv("PRUNE_IDLE_MS", "60000"))   # 0 disables (original behavior)
CRASH_BEFORE_ACK = os.getenv("CRASH_BEFORE_ACK", "0") == "1"  # TEST HOOK: die once after COMMIT, before XACK
SWEEP_EVERY_S, STALE_PENDING_S = 10, 20
MAX_ATTEMPTS = 5
FAULT_RATE = float(os.getenv("FAULT_RATE", "0"))


def process(conn, rid):
    """Idempotent: safe to run many times for the same reservation id."""
    with conn.transaction():
        cur = conn.cursor()
        row = cur.execute("SELECT event_id, status FROM reservations WHERE id=%s FOR UPDATE", (rid,)).fetchone()
        if not row or row[1] != "PENDING":
            return "skipped"                       # already decided (duplicate delivery)
        # Row lock on the event serialises all seat decisions for that event.
        cap, cnt = cur.execute("SELECT capacity, confirmed_count FROM events WHERE id=%s FOR UPDATE", (row[0],)).fetchone()
        if cnt < cap:
            cur.execute("UPDATE events SET confirmed_count=confirmed_count+1 WHERE id=%s", (row[0],))
            status, reason = "CONFIRMED", None
        else:
            status, reason = "REJECTED", "EVENT_FULL"
        cur.execute("UPDATE reservations SET status=%s, reason=%s, updated_at=now() WHERE id=%s", (status, reason, rid))
        if FAULT_RATE and random.random() < FAULT_RATE:
            raise RuntimeError("injected fault before COMMIT")   # whole transaction rolls back
        return status


def handle(conn, r, msg_id, fields):
    rid = fields["reservation_id"]
    req = fields.get("request_id", "-")
    try:
        decision = process(conn, rid)
        log.info("request_id=%s reservation_id=%s msg=%s decision=%s", req, rid, msg_id, decision)
        if CRASH_BEFORE_ACK and decision != "skipped" and r.set("hook:crash_before_ack", "1", nx=True):
            log.error("TEST HOOK: simulating crash after COMMIT and before XACK")
            os._exit(1)
        r.xack(STREAM, GROUP, msg_id)              # ack only AFTER the commit succeeded
    except psycopg.OperationalError:
        raise                                      # DB down: leave unacked, retry later
    except Exception as e:
        info = r.xpending_range(STREAM, GROUP, min=msg_id, max=msg_id, count=1)
        tries = info[0]["times_delivered"] if info else 1
        log.warning("request_id=%s reservation_id=%s failed attempt=%s: %s", req, rid, tries, e)
        if tries >= MAX_ATTEMPTS:                  # poison message: reject instead of looping forever
            with conn.transaction():
                conn.execute("UPDATE reservations SET status='REJECTED', reason='PROCESSING_ERROR', updated_at=now() "
                             "WHERE id=%s AND status='PENDING'", (rid,))
            r.xack(STREAM, GROUP, msg_id)


def sweep(conn, r):
    """Safety net: re-publish PENDING rows that never reached (or were lost from) Redis."""
    ids = conn.execute("SELECT id, request_id FROM reservations WHERE status='PENDING' AND created_at < now() - make_interval(secs => %s)",
                       (STALE_PENDING_S,)).fetchall()
    for rid, req in ids:
        r.xadd(STREAM, {"v": "1", "reservation_id": str(rid), "request_id": str(req), "enqueued_at": "sweeper"})
    if ids: log.info("re-queued %d stale pending", len(ids))


def prune_consumers(r):
    """Remove consumer records left behind by crashed workers (no pending work, idle for a long time)."""
    if not PRUNE_IDLE_MS: return
    for c in r.xinfo_consumers(STREAM, GROUP):
        if c["name"] != CONSUMER and c["pending"] == 0 and c["idle"] > PRUNE_IDLE_MS:
            r.xgroup_delconsumer(STREAM, GROUP, c["name"]); log.info("pruned dead consumer %s (idle %d ms)", c["name"], c["idle"])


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
            for msg_id, f in r.xautoclaim(STREAM, GROUP, CONSUMER, CLAIM_IDLE_MS, "0-0", count=10)[1]:
                handle(conn, r, msg_id, f)         # recover work from crashed consumers
            for _, msgs in r.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=10, block=2000) or []:
                for msg_id, f in msgs: handle(conn, r, msg_id, f)
            if time.time() - last_sweep > SWEEP_EVERY_S:
                sweep(conn, r); prune_consumers(r); last_sweep = time.time()
        except (redis.RedisError, psycopg.OperationalError) as e:
            log.warning("dependency unavailable (%s); retrying", type(e).__name__)
            r = None if isinstance(e, redis.RedisError) else r
            time.sleep(2)

if __name__ == "__main__":
    main()
