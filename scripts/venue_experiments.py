#!/usr/bin/env python3
"""Venue-change / notification experiments N01-N05 (+ N06 Redis outage at publish time, N07 failed deliveries visible).
Usage: FANFEST_MODE=native python scripts/venue_experiments.py <n01|n02|n03|n04|n05|n06|n07|all>
Logs: docs/experiment-logs/n0X_*.log.  Needs the system running (API on :8000, PostgreSQL, Redis).
Reservation processor is kept STOPPED during these experiments so reservation statuses cannot change (assignment rule)."""
import os, sys, time, json, uuid, pathlib, subprocess, urllib.request
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import experiments as E
from experiments import L, ok, block, psql, val, rcli, workers, hdr, start, MODE, ROOT, NATIVE_ENV, t

EV = 2                                   # Miami Heat Fan Watch Party
NDIR = pathlib.Path("/tmp/fanfest_notifier"); NDIR.mkdir(exist_ok=True)
CONFIRMED = [f"S{10001+i}" for i in range(8)]   # fictional confirmed attendees
REJECTED, PENDING_CODE, NONE_CODE = "S10009", "S10010", "S10011"

def notifier(n=1, **env):
    """Start n notifier processes (native) or the compose service (docker, n=1 only)."""
    stop_notifier()
    if MODE == "docker":
        subprocess.run(["docker", "compose", "up", "-d", "--force-recreate", "notifier"], cwd=ROOT, capture_output=True,
                       env={**os.environ, **{{"CRASH_BEFORE_ACK": "NOTIFIER_CRASH_BEFORE_ACK", "FAIL_CODES": "NOTIFIER_FAIL_CODES", "CLAIM_IDLE_MS": "NOTIFIER_CLAIM_IDLE_MS"}.get(k, k): str(v) for k, v in env.items()}}); time.sleep(3); return
    for i in range(n):
        pr = subprocess.Popen([sys.executable, "-u", str(ROOT / "notifier" / "notifier.py")], env={**os.environ, **NATIVE_ENV, "CLAIM_IDLE_MS": "4000", **{k: str(v) for k, v in env.items()}},
                              stdout=open(NDIR / f"n{i}.log", "a"), stderr=subprocess.STDOUT, start_new_session=True)
        (NDIR / f"n{i}.pid").write_text(str(pr.pid))
    time.sleep(2)
def stop_notifier():
    if MODE == "docker": subprocess.run(["docker", "compose", "stop", "notifier"], cwd=ROOT, capture_output=True); return
    for f in NDIR.glob("*.pid"):
        try: os.kill(int(f.read_text()), 15)
        except OSError: pass
        f.unlink()
    time.sleep(1)
def notifier_alive():
    for f in NDIR.glob("*.pid"):
        try: state = open(f"/proc/{f.read_text()}/stat").read().rsplit(")", 1)[1].split()[0]
        except OSError: continue
        if state != "Z": return True          # a crashed child that is not yet reaped shows as Z (zombie) = dead
    return False
def nlog(pat=""):
    if MODE == "docker": txt = subprocess.run(["docker", "compose", "logs", "notifier", "--since", "10m"], cwd=ROOT, capture_output=True, text=True).stdout
    else: txt = "".join(f"{f.stem}| {l}" for f in sorted(NDIR.glob("*.log")) for l in open(f))
    return E.grep(txt, pat) if pat else txt
def clear_nlogs():
    for f in NDIR.glob("*.log"): f.unlink()

def reset_state():
    """Known starting state for every experiment (deletes ONLY notification data and Miami reservations)."""
    stop_notifier(); workers(0); clear_nlogs()
    psql("DELETE FROM delivery_log; DELETE FROM notification_tasks; DELETE FROM venue_changes;")
    psql(f"DELETE FROM reservations WHERE event_id={EV}; UPDATE events SET confirmed_count=0, venue='Student Center Room 101', venue_version=0 WHERE id={EV};")
    rcli("DEL", "venue_notifications"); rcli("DEL", "hook:notifier_crash_before_ack")
    workers(1)                                           # reservation processor, only to confirm the 8 attendees
    for c in CONFIRMED: t.reserve(c, EV)
    t.wait_settled(40); workers(0)                       # freeze reservation statuses from here on
    # S10009: REJECTED row inserted directly (event is not actually full); S10010: PENDING (processor stopped, so it stays pending)
    psql(f"INSERT INTO reservations (request_id, event_id, attendee_id, status, reason) SELECT gen_random_uuid(), {EV}, id, 'REJECTED', 'EVENT_FULL' FROM attendees WHERE student_code='{REJECTED}'")
    t.reserve(PENDING_CODE, EV)

def venue_change(new_venue, change_id=None):
    t0 = time.time()
    body = {"new_venue": new_venue, **({"change_id": str(change_id)} if change_id else {})}
    s, b = t.call("POST", f"/organizer/events/{EV}/venue", body)
    return s, b, (time.time() - t0) * 1000

def state_block():
    return psql(f"""SELECT a.student_code, r.status, r.reason FROM reservations r JOIN attendees a ON a.id=r.attendee_id WHERE r.event_id={EV} ORDER BY 1""") + "\n" + \
           psql(f"SELECT id, venue, venue_version FROM events WHERE id={EV}") + "\n" + \
           psql("SELECT (SELECT count(*) FROM venue_changes) AS venue_changes, (SELECT count(*) FROM notification_tasks) AS tasks, (SELECT count(*) FROM delivery_log) AS delivery_rows") \
           + f"\nRedis stream length venue_notifications: {rcli('XLEN', 'venue_notifications') or 0}"
def wait_for(sql, want, timeout=40):
    end = time.time() + timeout
    while time.time() < end:
        if val(sql) == str(want): return True
        time.sleep(0.4)
    return False
def change_evidence(cid):
    return psql(f"SELECT change_id, version, previous_venue, new_venue, recipient_count FROM venue_changes WHERE change_id='{cid}'") + "\n" + \
           psql(f"SELECT status, count(*) FROM notification_tasks WHERE change_id='{cid}' GROUP BY 1 ORDER BY 1") + "\n" + \
           psql(f"""SELECT a.student_code, t.status, t.attempts, t.duplicate_skips, d.venue_version AS v, d.outcome, d.latest_at_delivery AS latest FROM notification_tasks t
                    JOIN attendees a ON a.id=t.attendee_id LEFT JOIN delivery_log d ON d.change_id=t.change_id AND d.attendee_id=t.attendee_id AND d.outcome='SUCCESS'
                    WHERE t.change_id='{cid}' ORDER BY 1""")
def recipients_match(cid):
    exp = set(val(f"SELECT string_agg(a.student_code, ',') FROM reservations r JOIN attendees a ON a.id=r.attendee_id WHERE r.event_id={EV} AND r.status='CONFIRMED'").split(","))
    got = set(val(f"SELECT string_agg(a.student_code, ',') FROM notification_tasks t JOIN attendees a ON a.id=t.attendee_id WHERE t.change_id='{cid}'").split(","))
    succ = val(f"SELECT count(*) FROM delivery_log WHERE change_id='{cid}' AND outcome='SUCCESS'")
    dist = val(f"SELECT count(DISTINCT attendee_id) FROM delivery_log WHERE change_id='{cid}' AND outcome='SUCCESS'")
    return exp == got, succ, dist
def venue_api(): return t.ev("Miami")["venue"], t.ev("Miami")["venue_version"]

# ---------------------------------------------------------------- N01
def n01():
    start("n01_change_while_running"); reset_state(); notifier(1, DELIVER_DELAY_MS=400)
    hdr("N01. Change the venue while the notification process is running", state_block(),
        "API answers 202 in well under a second while deliveries are still running; Miami venue becomes 'Student Center Room 204' (v1); exactly 8 tasks (S10001-S10008) and 8 SUCCESS delivery rows, one each; S10009 (REJECTED), S10010 (PENDING) and S10011 (no reservation) receive nothing.",
        "notifier running (simulated 400 ms per delivery); POST /api/organizer/events/2/venue {new_venue:'Student Center Room 204'}; read /api/events immediately; poll until 8 DELIVERED; query tables.")
    s, b, ms = venue_change("Student Center Room 204"); cid = b["change_id"]
    L(f"HTTP {s} in {ms:.0f} ms ->", json.dumps(b)); ok("organizer request returned 202", s == 202)
    left = val(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='PENDING'")
    L(f"tasks still PENDING right after the response: {left}"); ok("response did not wait for deliveries (tasks still pending when it returned)", int(left) > 0)
    ok("client API shows the new venue immediately", venue_api() == ("Student Center Room 204", 1)); L("GET /api/events -> Miami venue/version:", venue_api())
    ok("all 8 delivered", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='DELIVERED'", 8))
    block("change + task + delivery evidence", change_evidence(cid)); block("state after", state_block())
    m, succ, dist = recipients_match(cid); L(f"recipient set == confirmed set at acceptance: {m}; SUCCESS rows={succ}; distinct attendees={dist}")
    ok("recipient set equals the confirmed set", m); ok("8 SUCCESS rows for 8 distinct attendees", succ == dist == "8")
    ok("rejected / pending / unreserved attendees excluded", val(f"SELECT count(*) FROM delivery_log d JOIN attendees a ON a.id=d.attendee_id WHERE d.change_id='{cid}' AND a.student_code IN ('{REJECTED}','{PENDING_CODE}','{NONE_CODE}')") == "0")
    block("notifier log", nlog("result=")); return cid

# ---------------------------------------------------------------- N02
def n02():
    start("n02_notifier_down"); reset_state(); stop_notifier()
    hdr("N02. Stop the notification process, accept a venue change, restart the process", state_block(),
        "change accepted (202) with notifier down; venue v1 recorded; 8 PENDING tasks and 8 messages waiting in Redis, 0 deliveries; after restart all 8 delivered, 1 SUCCESS each.",
        "notifier stopped; POST venue change; inspect status endpoint and tables; start notifier; poll until 8 DELIVERED.")
    ok("notifier is not running", not notifier_alive())
    s, b, ms = venue_change("Student Center Room 204"); cid = b["change_id"]; L(f"HTTP {s} in {ms:.0f} ms ->", json.dumps(b))
    ok("change accepted while notifier down", s == 202 and b["recipient_count"] == 8)
    block("while notifier is DOWN: change, pending work, status endpoint", change_evidence(cid) + f"\nGET /api/organizer/notifications/status?change_id={cid} -> " +
          json.dumps(t.call("GET", f"/organizer/notifications/status?change_id={cid}")[1]) + f"\nRedis stream length: {rcli('XLEN', 'venue_notifications')}")
    ok("venue change recorded", val(f"SELECT count(*) FROM venue_changes WHERE change_id='{cid}'") == "1")
    ok("8 pending, 0 delivered", val(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='PENDING'") == "8" and val("SELECT count(*) FROM delivery_log") == "0")
    ok("client shows current venue even though nobody has been notified", venue_api() == ("Student Center Room 204", 1))
    L("-- restarting notifier"); notifier(1)
    ok("all 8 delivered after recovery", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='DELIVERED'", 8))
    block("after recovery", change_evidence(cid)); m, succ, dist = recipients_match(cid); ok("8 SUCCESS rows, 8 distinct attendees, recipient set correct", m and succ == dist == "8"); return cid

# ---------------------------------------------------------------- N03
def n03():
    start("n03_repeated_task"); reset_state(); notifier(2)           # TWO consumers: repeated messages may be processed concurrently
    hdr("N03. Deliver the same notification task more than once", state_block(),
        "after the first change is delivered (8 SUCCESS rows), re-publishing every task 3 more times (24 extra stream messages, consumed by 2 competing notifiers) and one task 10 more times leaves exactly 8 SUCCESS rows; duplicate_skips counts the repeats.",
        "change venue; wait for 8 DELIVERED; XADD the identical task messages again; wait until the stream is drained; compare delivery rows before and after.")
    s, b, ms = venue_change("Student Center Room 204"); cid = b["change_id"]
    ok("8 delivered first time", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='DELIVERED'", 8))
    before = val(f"SELECT count(*) FROM delivery_log WHERE change_id='{cid}' AND outcome='SUCCESS'"); L("SUCCESS rows before replay:", before)
    rows = [l.split("|") for l in val(f"SELECT task_id||'|'||attendee_id FROM notification_tasks WHERE change_id='{cid}'").splitlines()]
    n = 0
    for _ in range(3):
        for tid, att in rows: rcli("XADD", "venue_notifications", "*", "v", "1", "task_id", tid, "change_id", cid, "attendee_id", att, "venue_version", "1"); n += 1
    for _ in range(10): rcli("XADD", "venue_notifications", "*", "v", "1", "task_id", rows[0][0], "change_id", cid, "attendee_id", rows[0][1], "venue_version", "1"); n += 1
    L(f"injected {n} duplicate task messages")
    ok("all duplicate messages consumed", wait_for(f"SELECT coalesce(sum(duplicate_skips),0) FROM notification_tasks WHERE change_id='{cid}'", n, 60)); time.sleep(1)
    grp = rcli("XPENDING", "venue_notifications", "notifiers").splitlines()[0]; L("XPENDING (messages delivered but unacked):", grp)
    ok("all duplicates acknowledged", grp.strip() == "0")
    after = val(f"SELECT count(*) FROM delivery_log WHERE change_id='{cid}' AND outcome='SUCCESS'")
    L("SUCCESS rows after replay:", after); ok("still exactly 8 SUCCESS rows", after == before == "8")
    ok("no attendee has more than one SUCCESS row for this change", val(f"SELECT count(*) FROM (SELECT attendee_id FROM delivery_log WHERE change_id='{cid}' AND outcome='SUCCESS' GROUP BY 1 HAVING count(*)>1) x") == "0")
    block("per-attendee evidence (duplicate_skips = repeats recognised)", change_evidence(cid))
    skips = int(val(f"SELECT sum(duplicate_skips) FROM notification_tasks WHERE change_id='{cid}'")); L("total duplicate_skips:", skips); ok(f"all {n} duplicate messages recognised as duplicates", skips == n)
    block("notifier log: result=duplicate lines (count)", str(len(nlog("result=duplicate").splitlines())))
    block("backstop: try to insert a 2nd SUCCESS row directly in SQL", psql(f"INSERT INTO delivery_log (change_id, attendee_id, event_id, venue_version, new_venue, outcome, latest_at_delivery) SELECT change_id, attendee_id, event_id, venue_version, new_venue, 'SUCCESS', true FROM delivery_log WHERE change_id='{cid}' LIMIT 1"))
    ok("unique index rejected the second SUCCESS row", "one_success_per_change_attendee" in psql(f"INSERT INTO delivery_log (change_id, attendee_id, event_id, venue_version, new_venue, outcome, latest_at_delivery) SELECT change_id, attendee_id, event_id, venue_version, new_venue, 'SUCCESS', true FROM delivery_log WHERE change_id='{cid}' LIMIT 1"))
    return cid

# ---------------------------------------------------------------- N04
def n04():
    start("n04_second_change"); reset_state(); notifier(1)
    hdr("N04. Change the venue a second time", state_block(),
        "second change gets version 2 and a new change_id; it creates 8 new tasks and 8 new SUCCESS rows (16 total, 2 per attendee, one per change); the first change's rows are untouched; v1 notices are flagged as older, v2 as current; an organizer retry carrying the same change_id creates nothing new.",
        "change to Room 204 (v1), wait for delivery; change to 'Student Center Room 310' (v2), wait; query; look at the attendee-facing notification list; repeat the v2 request with its change_id.")
    s1, b1, _ = venue_change("Student Center Room 204"); c1 = b1["change_id"]
    ok("v1 delivered", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{c1}' AND status='DELIVERED'", 8))
    s2, b2, _ = venue_change("Student Center Room 310"); c2 = b2["change_id"]; L("change 1:", json.dumps(b1)); L("change 2:", json.dumps(b2))
    ok("distinct change ids and versions 1, 2", c1 != c2 and (b1["version"], b2["version"]) == (1, 2) and b2["previous_venue"] == "Student Center Room 204")
    ok("v2 delivered", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{c2}' AND status='DELIVERED'", 8))
    block("change 1 evidence", change_evidence(c1)); block("change 2 evidence", change_evidence(c2))
    block("delivery_log summary per change", psql("SELECT v.version, d.change_id, count(*) AS success_rows, count(DISTINCT d.attendee_id) AS attendees, bool_and(d.latest_at_delivery) AS all_latest_when_delivered FROM delivery_log d JOIN venue_changes v USING (change_id) WHERE outcome='SUCCESS' GROUP BY 1,2 ORDER BY 1"))
    ok("16 SUCCESS rows: 8 per change", val("SELECT count(*) FROM delivery_log WHERE outcome='SUCCESS'") == "16" and recipients_match(c1)[1:] == ("8", "8") and recipients_match(c2)[1:] == ("8", "8"))
    ok("v1 deliveries were 'latest' when sent, v2 were too (v1 notifications sent before v2 existed)", val(f"SELECT bool_and(latest_at_delivery) FROM delivery_log WHERE change_id='{c1}'") == "t")
    s, notes = t.call("GET", "/notifications?student_code=S10001"); block("client view: GET /api/notifications?student_code=S10001", json.dumps(notes, indent=1))
    ok("attendee sees v2 as current and v1 as older/superseded", [(n["venue_version"], n["is_latest"]) for n in notes] == [(2, True), (1, False)])
    ok("event interface shows the current venue (v2)", venue_api() == ("Student Center Room 310", 2))
    s3, b3, _ = venue_change("Student Center Room 310", change_id=c2); L("organizer retry with change_id of v2 ->", s3, json.dumps(b3))
    ok("retrying the same organizer request is recognised (200, duplicate) and creates nothing", s3 == 200 and val("SELECT count(*) FROM venue_changes") == "2" and val("SELECT count(*) FROM notification_tasks") == "16")
    return c1, c2

# ---------------------------------------------------------------- N05
def n05():
    start("n05_crash_before_ack"); reset_state(); notifier(1, CRASH_BEFORE_ACK=1, DELIVER_DELAY_MS=200)
    hdr("N05. Interrupt the worker after it records a delivery but before it acknowledges, then restart it", state_block(),
        "worker dies (exit 1) after committing the first delivery and before XACK; DB shows 1 SUCCESS row, 7 PENDING tasks; Redis shows 1 message pending-unacked + 7 never delivered; after restart the unacked message is re-claimed and recognised as a duplicate (duplicate_skips=1, no new SUCCESS row) and the other 7 are delivered: 8 SUCCESS rows total.",
        "start notifier with CRASH_BEFORE_ACK=1 (test hook, fires once via a Redis key); POST venue change; wait for process death; inspect DB + XPENDING; restart notifier without the hook; wait; inspect.")
    s, b, ms = venue_change("Student Center Room 204"); cid = b["change_id"]; L(f"HTTP {s} ->", json.dumps(b))
    end = time.time() + 20
    while notifier_alive() and time.time() < end: time.sleep(0.3)
    ok("notifier process died", not notifier_alive())
    block("notifier log at the time of death", nlog())
    block("AFTER CRASH: database", change_evidence(cid))
    xp = rcli("XPENDING", "venue_notifications", "notifiers", "-", "+", "10"); block("AFTER CRASH: Redis pending entries (delivered, not acknowledged)", xp)
    ok("exactly 1 SUCCESS row recorded before the crash", val(f"SELECT count(*) FROM delivery_log WHERE change_id='{cid}' AND outcome='SUCCESS'") == "1")
    ok("7 tasks still PENDING (work not lost)", val(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='PENDING'") == "7")
    ok("1 message delivered-but-unacknowledged in Redis", rcli("XPENDING", "venue_notifications", "notifiers").splitlines()[0].strip() == "1")
    L("-- restarting notifier (no crash hook); the abandoned message becomes claimable after CLAIM_IDLE_MS=4000"); notifier(1)
    ok("all 8 delivered after restart", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='DELIVERED'", 8, 40))
    time.sleep(2); block("AFTER RECOVERY: database", change_evidence(cid)); m, succ, dist = recipients_match(cid)
    ok("exactly 8 SUCCESS rows for 8 distinct attendees (no duplicate, none lost)", m and succ == dist == "8")
    ok("the re-delivered message was recognised as a duplicate (duplicate_skips total = 1)", val(f"SELECT sum(duplicate_skips) FROM notification_tasks WHERE change_id='{cid}'") == "1")
    ok("nothing left unacknowledged in Redis", rcli("XPENDING", "venue_notifications", "notifiers").splitlines()[0].strip() == "0")
    block("notifier log after restart", nlog("result=")); return cid

# ---------------------------------------------------------------- N06 (extra)
def n06():
    start("n06_redis_down_at_publish"); reset_state(); notifier(1)
    hdr("N06 (extra). Venue change saved but Redis is down, so publishing notification work fails", state_block(),
        "API still records the change (202) with published_to_queue=0 / unpublished_recoverable=8; tasks stay PENDING with last_published_at NULL; once Redis is back the notifier's sweeper publishes them and all 8 are delivered once.",
        "stop Redis; POST venue change; inspect DB; start Redis; wait for sweeper (<= ~20 s).")
    subprocess.run(["redis-cli", "shutdown"], capture_output=True); time.sleep(1.5)
    s, b, ms = venue_change("Student Center Room 204"); cid = b.get("change_id"); L(f"HTTP {s} in {ms:.0f} ms ->", json.dumps(b))
    ok("change accepted although Redis is down", s == 202 and b["published_to_queue"] == 0 and b["unpublished_recoverable"] == 8)
    block("DB while Redis is down", change_evidence(cid) + "\n" + psql(f"SELECT count(*) AS never_published FROM notification_tasks WHERE change_id='{cid}' AND last_published_at IS NULL"))
    ok("8 tasks pending and never published", val(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='PENDING' AND last_published_at IS NULL") == "8")
    os.makedirs("/tmp/fanfest_redis", exist_ok=True)
    subprocess.run(["redis-server", "--port", "6379", "--daemonize", "yes", "--appendonly", "yes", "--appendfsync", "everysec", "--dir", "/tmp/fanfest_redis", "--logfile", "/tmp/fanfest_redis/redis.log"], capture_output=True)
    L("-- Redis restarted; waiting for the notifier's sweeper")
    ok("sweeper published and notifier delivered all 8", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='DELIVERED'", 8, 60))
    block("after recovery", change_evidence(cid)); m, succ, dist = recipients_match(cid); ok("8 SUCCESS rows, 8 distinct attendees", m and succ == dist == "8")
    block("notifier log", nlog("sweeper|unavailable")); return cid

# ---------------------------------------------------------------- N07 (extra)
def n07():
    start("n07_failed_deliveries"); reset_state(); notifier(1, FAIL_CODES="S10003")
    hdr("N07 (extra). Status visibility with a permanently failing recipient", state_block(),
        "7 tasks DELIVERED, S10003's task is retried 3 times then marked FAILED (3 FAILED log rows, 0 SUCCESS); the status endpoint shows {DELIVERED:7, FAILED:1}.",
        "start notifier with FAIL_CODES=S10003 (test hook); POST venue change; wait; call status endpoints.")
    s, b, _ = venue_change("Student Center Room 204"); cid = b["change_id"]
    ok("7 delivered and 1 failed", wait_for(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='FAILED'", 1, 90) and val(f"SELECT count(*) FROM notification_tasks WHERE change_id='{cid}' AND status='DELIVERED'") == "7")
    block("GET /api/organizer/notifications/status", json.dumps(t.call("GET", f"/organizer/notifications/status?change_id={cid}")[1]))
    block("GET /api/organizer/venue-changes?event_id=2", json.dumps(t.call("GET", f"/organizer/venue-changes?event_id={EV}")[1], indent=1))
    block("failed task and attempts", psql(f"SELECT a.student_code, t.status, t.attempts, t.last_error FROM notification_tasks t JOIN attendees a ON a.id=t.attendee_id WHERE t.change_id='{cid}' AND t.status<>'DELIVERED'") + "\n" +
          psql(f"SELECT outcome, count(*) FROM delivery_log WHERE change_id='{cid}' GROUP BY 1 ORDER BY 1"))
    ok("failed recipient has 0 SUCCESS rows", val(f"SELECT count(*) FROM delivery_log d JOIN attendees a ON a.id=d.attendee_id WHERE d.change_id='{cid}' AND a.student_code='S10003' AND d.outcome='SUCCESS'") == "0")

if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    names = ["n01", "n02", "n03", "n04", "n05", "n06", "n07"] if which == "all" else [which]
    try:
        for n in names: globals()[n](); L("")
    finally:
        stop_notifier()
    print("\nFAILED CHECKS:", E.FAILS or "none"); sys.exit(1 if E.FAILS else 0)
