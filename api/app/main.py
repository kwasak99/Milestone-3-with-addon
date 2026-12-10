"""API service. Validates requests, records them as PENDING in PostgreSQL, then
publishes the reservation id to a Redis Stream. It NEVER confirms a seat itself."""
import os, uuid, logging
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from typing import Optional

import psycopg, redis
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from fastapi import FastAPI, Header, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s api %(message)s")
log = logging.getLogger("api")
STREAM = "reservation_requests"
pool = ConnectionPool(os.environ["DATABASE_URL"], min_size=1, max_size=10, open=False,
                      timeout=3, kwargs={"row_factory": dict_row})
rds = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True,
                           socket_connect_timeout=2, socket_timeout=2)


@asynccontextmanager
async def lifespan(app):
    pool.open(wait=False)
    yield
    pool.close()

app = FastAPI(title="Campus Fan Fest Reservations", lifespan=lifespan)


class Problem(Exception):
    def __init__(self, status, code, message, **extra):
        self.status, self.body = status, {"error": code, "message": message, **extra}


@app.exception_handler(Problem)
async def problem_handler(_, e): return JSONResponse(e.body, status_code=e.status)

@app.exception_handler(RequestValidationError)
async def validation_handler(_, e):
    def field(loc):
        name = ".".join(str(p) for p in loc[1:])
        return "body" if not name or name.isdigit() else name   # JSON syntax errors have no field name
    details = [{"field": field(x["loc"]), "message": x["msg"]} for x in e.errors()]
    return JSONResponse({"error": "validation_failed",
                         "message": "Request was rejected before any reservation was created.",
                         "details": details}, status_code=422)

@app.exception_handler(psycopg.OperationalError)
@app.exception_handler(PoolTimeout)
async def db_down(_, e):
    return JSONResponse({"error": "database_unavailable", "status": None,
                         "message": "No reservation was created. Please try again shortly."}, status_code=503)


class ReserveIn(BaseModel):
    student_code: str = Field(pattern=r"^S\d{5}$", description="e.g. S10001")
    event_id: int = Field(gt=0)
    request_id: Optional[uuid.UUID] = None


VIEW = """SELECT r.id, r.request_id, r.status, r.reason, r.created_at, r.updated_at,
                 e.id AS event_id, e.name AS event_name, a.student_code
          FROM reservations r JOIN events e ON e.id=r.event_id JOIN attendees a ON a.id=r.attendee_id"""

def clean(row):
    row = dict(row)
    for k in ("id", "request_id"): row[k] = str(row[k])
    for k in ("created_at", "updated_at"): row[k] = row[k].isoformat()
    return row


@app.get("/api/health")
def health():
    out = {}
    try:
        with pool.connection() as c: c.execute("SELECT 1"); out["postgres"] = "up"
    except Exception: out["postgres"] = "down"
    try: rds.ping(); out["redis"] = "up"
    except Exception: out["redis"] = "down"
    return JSONResponse(out, status_code=200 if set(out.values()) == {"up"} else 503)


@app.get("/api/events")
def events():
    with pool.connection() as c:
        rows = c.execute("""SELECT e.id, e.name, e.campus, e.venue, e.venue_version, e.capacity, e.confirmed_count, e.is_test_fixture,
              (SELECT count(*) FROM reservations r WHERE r.event_id=e.id AND r.status='PENDING') AS pending
              FROM events e ORDER BY e.is_test_fixture, e.id""").fetchall()
    return [{**r, "available": r["capacity"] - r["confirmed_count"]} for r in rows]


@app.get("/api/attendees")
def attendees():
    with pool.connection() as c:
        return c.execute("SELECT student_code, full_name FROM attendees ORDER BY student_code").fetchall()


@app.post("/api/reservations")
def reserve(body: ReserveIn, idempotency_key: Optional[uuid.UUID] = Header(default=None)):
    request_id = body.request_id or idempotency_key or uuid.uuid4()
    with pool.connection() as c:
        with c.transaction():
            ev = c.execute("SELECT id FROM events WHERE id=%s", (body.event_id,)).fetchone()
            if not ev: raise Problem(404, "event_not_found", f"No event with id {body.event_id}.")
            at = c.execute("SELECT id FROM attendees WHERE student_code=%s", (body.student_code,)).fetchone()
            if not at: raise Problem(404, "attendee_not_found", f"No attendee {body.student_code}.")

            prior = c.execute("SELECT id, event_id, attendee_id FROM reservations WHERE request_id=%s", (request_id,)).fetchone()
            if prior and (prior["event_id"], prior["attendee_id"]) != (ev["id"], at["id"]):
                raise Problem(409, "request_id_reused", "That request_id belongs to a different reservation.")
            new = None
            if not prior:  # unique constraints decide races: ON CONFLICT swallows the loser
                new = c.execute("""INSERT INTO reservations (request_id, event_id, attendee_id)
                                   VALUES (%s,%s,%s) ON CONFLICT DO NOTHING RETURNING id""",
                                (request_id, ev["id"], at["id"])).fetchone()
            if new: rid = new["id"]
            elif prior: rid = prior["id"]
            else:  # same attendee+event (or same request_id) already exists: return the newest, live first.
                # NOT limited to live rows: the winner may already have been decided REJECTED by the worker.
                rid = c.execute("""SELECT id FROM reservations
                                   WHERE request_id=%s OR (event_id=%s AND attendee_id=%s)
                                   ORDER BY (status IN ('PENDING','CONFIRMED')) DESC, created_at DESC LIMIT 1""",
                                (request_id, ev["id"], at["id"])).fetchone()["id"]
        res = clean(c.execute(VIEW + " WHERE r.id=%s", (rid,)).fetchone())
    res["duplicate"] = not new
    log.info("request_id=%s received student=%s event=%s -> reservation_id=%s status=%s", request_id, body.student_code, body.event_id, res["id"], res["status"])

    if res["status"] == "PENDING":  # row is durable BEFORE we enqueue (outbox-style)
        try:
            rds.xadd(STREAM, {"v": "1", "reservation_id": res["id"], "request_id": res["request_id"],
                              "enqueued_at": datetime.now(timezone.utc).isoformat()})
            log.info("request_id=%s reservation_id=%s stored=PENDING enqueued duplicate=%s", res["request_id"], res["id"], res["duplicate"])
        except redis.RedisError as e:
            log.warning("request_id=%s reservation_id=%s stored=PENDING enqueue_failed=%s", res["request_id"], res["id"], type(e).__name__)
            res["error"] = "queue_unavailable"
            res["message"] = ("Request recorded but NOT confirmed: the processing queue is unavailable. "
                              "It stays PENDING and will be re-queued automatically. Do not assume you have a seat.")
            return JSONResponse(res, status_code=503)
        res["message"] = "Request accepted. It is pending until the processor confirms or rejects it."
        return JSONResponse(res, status_code=202)
    res["message"] = f"Request already {res['status'].lower()}."
    return JSONResponse(res, status_code=200)


@app.get("/api/reservations/{rid}")
def get_reservation(rid: uuid.UUID):
    with pool.connection() as c:
        row = c.execute(VIEW + " WHERE r.id=%s", (rid,)).fetchone()
    if not row: raise Problem(404, "reservation_not_found", "No such reservation.")
    return clean(row)


@app.get("/api/reservations")
def list_reservations(student_code: Optional[str] = Query(None, pattern=r"^S\d{5}$"),
                      event_id: Optional[int] = None,
                      status: Optional[str] = Query(None, pattern="^(PENDING|CONFIRMED|REJECTED)$")):
    if not (student_code or event_id or status):
        raise Problem(422, "filter_required", "Provide student_code, event_id or status.")
    where, args = [], []
    for col, val in (("a.student_code", student_code), ("e.id", event_id), ("r.status", status)):
        if val is not None: where.append(f"{col}=%s"); args.append(val)
    with pool.connection() as c:
        rows = c.execute(VIEW + " WHERE " + " AND ".join(where) + " ORDER BY r.created_at LIMIT 1000", args).fetchall()
    return [clean(r) for r in rows]


@app.get("/api/report")
def report():
    """Integrity report: stored counter must equal the number of CONFIRMED rows."""
    with pool.connection() as c:
        rows = c.execute("""SELECT e.id, e.name, e.capacity, e.confirmed_count,
            count(*) FILTER (WHERE r.status='CONFIRMED') AS confirmed_rows,
            count(*) FILTER (WHERE r.status='PENDING')   AS pending,
            count(*) FILTER (WHERE r.status='REJECTED')  AS rejected
            FROM events e LEFT JOIN reservations r ON r.event_id=e.id GROUP BY e.id ORDER BY e.id""").fetchall()
    for r in rows:
        r["consistent"] = r["confirmed_rows"] == r["confirmed_count"] <= r["capacity"]
    return {"all_consistent": all(r["consistent"] for r in rows), "events": rows}



# ---------------- venue changes + notifications ----------------
NOTIFY_STREAM = "venue_notifications"


class VenueChangeIn(BaseModel):
    new_venue: str = Field(min_length=1, max_length=120)
    change_id: Optional[uuid.UUID] = None   # optional idempotency key for the organizer's request


def publish_tasks(tasks):
    """Best-effort publish of notification tasks to Redis. Marks last_published_at only for tasks that were XADDed.
    Failure here NEVER undoes the venue change: unpublished tasks stay PENDING with last_published_at NULL and the
    notifier's sweeper publishes them later."""
    published = 0
    try:
        for t in tasks:
            rds.xadd(NOTIFY_STREAM, {"v": "1", "task_id": str(t["task_id"]), "change_id": str(t["change_id"]),
                                     "attendee_id": str(t["attendee_id"]), "venue_version": str(t["version"])})
            with pool.connection() as c:
                c.execute("UPDATE notification_tasks SET last_published_at=now() WHERE task_id=%s", (t["task_id"],))
            published += 1
    except redis.RedisError as e:
        log.warning("venue change publish failed after %d/%d tasks: %s", published, len(tasks), type(e).__name__)
    return published


@app.post("/api/organizer/events/{event_id}/venue")
def change_venue(event_id: int, body: VenueChangeIn):
    """Organizer request. ONE PostgreSQL transaction records the change, bumps the event's venue/version and
    snapshots the recipients (CONFIRMED reservations at this moment). Notification delivery happens later, elsewhere."""
    with pool.connection() as c:
        with c.transaction():
            ev = c.execute("SELECT id, venue, venue_version FROM events WHERE id=%s FOR UPDATE", (event_id,)).fetchone()
            if not ev: raise Problem(404, "event_not_found", f"No event with id {event_id}.")
            if body.change_id:   # organizer retry of the same request must not create a second change
                prior = c.execute("SELECT * FROM venue_changes WHERE change_id=%s", (body.change_id,)).fetchone()
                if prior:
                    if prior["event_id"] != event_id or prior["new_venue"] != body.new_venue:
                        raise Problem(409, "change_id_reused", "That change_id belongs to a different venue change.")
                    return JSONResponse({**{k: str(v) for k, v in prior.items()}, "duplicate": True}, status_code=200)
            if body.new_venue == ev["venue"]:
                raise Problem(409, "venue_unchanged", "The event is already at that venue.")
            version = ev["venue_version"] + 1
            ch = c.execute("""INSERT INTO venue_changes (change_id, event_id, version, previous_venue, new_venue, recipient_count)
                              VALUES (COALESCE(%s, gen_random_uuid()), %s, %s, %s, %s, 0) RETURNING change_id""",
                           (body.change_id, event_id, version, ev["venue"], body.new_venue)).fetchone()
            c.execute("UPDATE events SET venue=%s, venue_version=%s WHERE id=%s", (body.new_venue, version, event_id))
            tasks = c.execute("""INSERT INTO notification_tasks (change_id, attendee_id)
                                 SELECT %s, r.attendee_id FROM reservations r WHERE r.event_id=%s AND r.status='CONFIRMED'
                                 RETURNING task_id, change_id, attendee_id""", (ch["change_id"], event_id)).fetchall()
            c.execute("UPDATE venue_changes SET recipient_count=%s WHERE change_id=%s", (len(tasks), ch["change_id"]))
    for t in tasks: t["version"] = version
    published = publish_tasks(tasks)        # AFTER commit; the organizer never waits for deliveries
    log.info("venue_change change_id=%s event=%s v%s '%s'->'%s' recipients=%d published=%d",
             ch["change_id"], event_id, version, ev["venue"], body.new_venue, len(tasks), published)
    return JSONResponse({"change_id": str(ch["change_id"]), "event_id": event_id, "version": version,
                         "previous_venue": ev["venue"], "new_venue": body.new_venue,
                         "recipient_count": len(tasks), "published_to_queue": published,
                         "unpublished_recoverable": len(tasks) - published, "duplicate": False,
                         "message": "Venue change recorded. Notifications are delivered in the background."}, status_code=202)


@app.get("/api/organizer/venue-changes")
def list_venue_changes(event_id: Optional[int] = None):
    with pool.connection() as c:
        rows = c.execute("""SELECT v.change_id, v.event_id, v.version, v.previous_venue, v.new_venue, v.recipient_count, v.created_at,
              count(*) FILTER (WHERE t.status='PENDING')   AS pending,
              count(*) FILTER (WHERE t.status='DELIVERED') AS delivered,
              count(*) FILTER (WHERE t.status='FAILED')    AS failed
              FROM venue_changes v LEFT JOIN notification_tasks t USING (change_id)
              WHERE (%s::int IS NULL OR v.event_id=%s) GROUP BY v.change_id ORDER BY v.event_id, v.version""",
                         (event_id, event_id)).fetchall()
    return [{**r, "change_id": str(r["change_id"]), "created_at": r["created_at"].isoformat()} for r in rows]


@app.get("/api/organizer/notifications/status")
def notification_status(change_id: Optional[uuid.UUID] = None):
    """Pending / delivered / failed notification work, overall or for one change."""
    with pool.connection() as c:
        rows = c.execute("""SELECT status, count(*) AS tasks FROM notification_tasks
                            WHERE (%s::uuid IS NULL OR change_id=%s) GROUP BY status ORDER BY status""", (change_id, change_id)).fetchall()
        unpub = c.execute("""SELECT count(*) AS n FROM notification_tasks WHERE status='PENDING' AND last_published_at IS NULL
                             AND (%s::uuid IS NULL OR change_id=%s)""", (change_id, change_id)).fetchone()["n"]
        succ = c.execute("""SELECT count(*) AS n FROM delivery_log WHERE outcome='SUCCESS' AND (%s::uuid IS NULL OR change_id=%s)""",
                         (change_id, change_id)).fetchone()["n"]
    return {"by_status": {r["status"]: r["tasks"] for r in rows}, "pending_never_published": unpub, "successful_deliveries": succ}


@app.get("/api/notifications")
def my_notifications(student_code: str = Query(pattern=r"^S\d{5}$")):
    """What this attendee was told, newest first. is_latest=false marks a notice superseded by a later venue change."""
    with pool.connection() as c:
        rows = c.execute("""SELECT d.change_id, d.event_id, e.name AS event_name, d.venue_version, d.new_venue, d.delivered_at,
                   (d.venue_version = e.venue_version) AS is_latest, e.venue AS current_venue, e.venue_version AS current_version
                   FROM delivery_log d JOIN events e ON e.id=d.event_id JOIN attendees a ON a.id=d.attendee_id
                   WHERE a.student_code=%s AND d.outcome='SUCCESS' ORDER BY d.event_id, d.venue_version DESC""", (student_code,)).fetchall()
    return [{**r, "change_id": str(r["change_id"]), "delivered_at": r["delivered_at"].isoformat()} for r in rows]


app.mount("/", StaticFiles(directory=os.path.join(os.path.dirname(__file__), "..", "static"), html=True), name="static")
