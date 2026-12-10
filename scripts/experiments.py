#!/usr/bin/env python3
"""Experiments for concurrency, failure, recovery, query processing, indexing and fragmentation.
Usage: python scripts/experiments.py <e1|e2|e3|e4|e5|e6|e7|e9|all>
Each experiment writes docs/experiment-logs/<name>.log (starting state, prediction, procedure, actual result, evidence).
Default mode drives Docker Compose. FANFEST_MODE=native drives local psql/redis-cli/worker processes (used for development)."""
import os, re, sys, time, json, uuid, pathlib, subprocess, urllib.request, urllib.error
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import tools as t

MODE = os.getenv("FANFEST_MODE", "docker")
LOGDIR = ROOT / "docs" / "experiment-logs"; LOGDIR.mkdir(parents=True, exist_ok=True)
WDIR = pathlib.Path("/tmp/fanfest_workers")
NATIVE_ENV = {"DATABASE_URL": "postgresql://fanfest:fanfest_dev_only@localhost/fanfest", "REDIS_URL": "redis://localhost:6379/0"}
FAILS = []
_log = None

# ---------- logging ----------
def start(name):
    global _log; _log = open(LOGDIR / f"{name}.log", "w"); return name
def L(*a):
    line = " ".join(str(x) for x in a); print(line); _log.write(line + "\n"); _log.flush()
def ok(label, cond):
    L(("PASS " if cond else "FAIL ") + label)
    if not cond: FAILS.append(label)
    return cond
def block(title, text): L(f"--- {title}"); L(text)

# ---------- plumbing ----------
def sqlpath(rel):
    if MODE == "docker":
        return "/docker-entrypoint-initdb.d/" + rel[len("db/init/"):] if rel.startswith("db/init/") else "/experiments/" + rel[len("db/experiments/"):]
    return str(ROOT / rel)
def psql(sql=None, db="fanfest", file=None):
    if MODE == "docker":
        base, env = ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "fanfest", "-d", db], None
    else:
        base, env = ["psql", "-h", "localhost", "-U", "fanfest", "-d", db], {**os.environ, "PGPASSWORD": "fanfest_dev_only"}
    cmd = base + ["-X", "-P", "pager=off"] + (["-f", sqlpath(file)] if file else ["-c", sql])
    p = subprocess.run(cmd, capture_output=True, text=True, env=env, cwd=ROOT)
    return (p.stdout + p.stderr).strip()
def val(sql, db="fanfest"):
    """single value from a query, as a string"""
    base = (["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "fanfest", "-d", db] if MODE == "docker"
            else ["psql", "-h", "localhost", "-U", "fanfest", "-d", db])
    env = None if MODE == "docker" else {**os.environ, "PGPASSWORD": "fanfest_dev_only"}
    return subprocess.run(base + ["-X", "-t", "-A", "-c", sql], capture_output=True, text=True, env=env, cwd=ROOT).stdout.strip()
def rcli(*a):
    base = ["docker", "compose", "exec", "-T", "redis", "redis-cli"] if MODE == "docker" else ["redis-cli"]
    return subprocess.run(base + list(a), capture_output=True, text=True, cwd=ROOT).stdout.strip()
def workers(n, fresh_logs=True, **env):
    """Stop all workers, then start n with the given test-hook environment."""
    base = {"FAULT_RATE": "0", "CRASH_BEFORE_ACK": "0", "CLAIM_IDLE_MS": "15000"}; base.update({k: str(v) for k, v in env.items()})
    if MODE == "docker":
        if n == 0: subprocess.run(["docker", "compose", "stop", "worker"], cwd=ROOT, capture_output=True)
        else: subprocess.run(["docker", "compose", "up", "-d", "--force-recreate", "--scale", f"worker={n}", "worker"],
                             cwd=ROOT, capture_output=True, env={**os.environ, **base})
    else:
        WDIR.mkdir(exist_ok=True)
        for f in WDIR.glob("*.pid"):
            try: os.kill(int(f.read_text()), 15)
            except OSError: pass
            f.unlink()
        if fresh_logs:
            for f in WDIR.glob("*.log"): f.unlink()
        time.sleep(1)
        for i in range(n):
            pr = subprocess.Popen([os.getenv("WORKER_PYTHON", sys.executable), "-u", str(ROOT / "worker" / "worker.py")], env={**os.environ, **NATIVE_ENV, **base},
                                  stdout=open(WDIR / f"w{i}.log", "a"), stderr=subprocess.STDOUT, start_new_session=True)
            (WDIR / f"w{i}.pid").write_text(str(pr.pid))
    time.sleep(2.5)
def worker_log():
    if MODE == "docker":
        return subprocess.run(["docker", "compose", "logs", "worker", "--since", "10m"], cwd=ROOT, capture_output=True, text=True).stdout
    return "".join("".join(f"{f.stem}| {ln}" for ln in open(f)) for f in sorted(WDIR.glob("*.log")))
def grep(text, pat): return "\n".join(l for l in text.splitlines() if re.search(pat, l))
def reset(*ids):
    s = ",".join(map(str, ids)); psql(f"DELETE FROM reservations WHERE event_id IN ({s}); UPDATE events SET confirmed_count=0 WHERE id IN ({s});")
    rcli("DEL", "hook:crash_before_ack")
def state(eid):
    return psql(f"""SELECT e.id, e.capacity, e.confirmed_count, e.capacity-e.confirmed_count AS remaining,
      count(r.id) FILTER (WHERE r.status='CONFIRMED') AS confirmed_rows, count(r.id) FILTER (WHERE r.status='PENDING') AS pending,
      count(r.id) FILTER (WHERE r.status='REJECTED') AS rejected FROM events e LEFT JOIN reservations r ON r.event_id=e.id WHERE e.id={eid} GROUP BY e.id""")
def status_of(rid): return t.call("GET", f"/reservations/{rid}")[1].get("status")
def wait_status(rid, want, timeout=40):
    end = time.time() + timeout
    while time.time() < end:
        if status_of(rid) == want: return True
        time.sleep(0.5)
    return False
def fingerprint():
    return psql("""SELECT md5(coalesce((SELECT string_agg(id::text||status||coalesce(reason,''),',' ORDER BY id) FROM reservations),''))
                 || md5((SELECT string_agg(id::text||confirmed_count,',' ORDER BY id) FROM events)) AS fingerprint""").splitlines()[2].strip()
def hdr(title, start_state, prediction, procedure):
    L("=" * 78); L(title); L("=" * 78); L("STARTING STATE:"); L(start_state); L("PREDICTION:", prediction); L("PROCEDURE:", procedure); L("ACTUAL RESULT AND EVIDENCE:")

# ---------- experiments ----------
def e1():
    start("e1_concurrency"); fx = 4; reset(fx); workers(2)
    hdr("E1. Concurrency control: 24 overlapping requests, 5 seats, 2 competing workers", state(fx),
        "exactly 5 CONFIRMED, 19 REJECTED (EVENT_FULL), confirmed_count 5, remaining 0, no 500s.",
        "reset test event 4 (capacity 5); start 2 workers; fire 24 simultaneous POSTs, one per distinct attendee S10001..S10024; wait until nothing is pending.")
    with ThreadPoolExecutor(24) as ex: res = list(ex.map(lambda c: t.reserve(c, fx), t.CODES))
    block("HTTP responses from the API", dict(Counter(s for s, _ in res)))
    ok("all 24 requests answered 202 PENDING (none lost, none 5xx)", Counter(s for s, _ in res) == {202: 24})
    ok("all settled", t.wait_settled())
    block("final state of event 4", state(fx))
    block("request outcomes", psql(f"SELECT status, coalesce(reason,'-') AS reason, count(*) FROM reservations WHERE event_id={fx} GROUP BY 1,2 ORDER BY 1"))
    block("who got the seats (decision order)", psql(f"SELECT a.student_code, r.status FROM reservations r JOIN attendees a ON a.id=r.attendee_id WHERE r.event_id={fx} AND r.status='CONFIRMED' ORDER BY r.updated_at"))
    wl = grep(worker_log(), "decision=(CONFIRMED|REJECTED)")
    block("decisions logged per worker process (shows both workers competed)", "\n".join(f"{k}: {v}" for k, v in sorted(Counter(re.split(r"[ |]", l)[0] for l in wl.splitlines()).items())))
    row = psql(f"SELECT confirmed_count, capacity FROM events WHERE id={fx}").splitlines()[2].split("|")
    ok("confirmed_count == capacity == 5", int(row[0]) == int(row[1]) == 5)
    ok("exactly 19 rejected EVENT_FULL", "19" in psql(f"SELECT count(*) FROM reservations WHERE event_id={fx} AND reason='EVENT_FULL'"))
    block("backstop: try to break the invariant directly in SQL (what a buggy worker would do)",
          psql(f"UPDATE events SET confirmed_count = capacity + 1 WHERE id={fx};") + "\n" + state(fx))
    ok("database CHECK rejected the oversell; state unchanged", "confirmed_within_capacity" in psql(f"UPDATE events SET confirmed_count = capacity + 1 WHERE id={fx};"))

def e2():
    start("e2_duplicates"); ev = 5; reset(ev); workers(1); code = "S10001"
    hdr("E2. Duplicate handling", state(ev),
        "one reservation row and one consumed seat for S10001, however many times and however it is repeated.",
        "A) same request_id sent 6 times concurrently; B) 6 DIFFERENT request_ids for the same attendee+event, concurrently; C) a new request after the seat is confirmed.")
    rq = uuid.uuid4()
    with ThreadPoolExecutor(6) as ex: a = list(ex.map(lambda _: t.reserve(code, ev, rq), range(6)))
    block("A) same request_id x6: (HTTP, reservation id, duplicate flag)", "\n".join(f"{s} {b['id'][:8]} duplicate={b['duplicate']}" for s, b in a))
    ok("A) one distinct reservation id, exactly one non-duplicate", len({b["id"] for _, b in a}) == 1 and sum(not b["duplicate"] for _, b in a) == 1)
    with ThreadPoolExecutor(6) as ex: b_ = list(ex.map(lambda _: t.reserve(code, ev), range(6)))
    block("B) 6 different request_ids: (HTTP, reservation id, duplicate flag)", "\n".join(f"{s} {b['id'][:8]} duplicate={b['duplicate']}" for s, b in b_))
    ok("B) every request mapped to the same reservation", {b["id"] for _, b in b_} == {a[0][1]["id"]})
    ok("settled", t.wait_settled())
    s, c = t.reserve(code, ev)
    block("C) new request after confirmation", f"HTTP {s} status={c['status']} duplicate={c['duplicate']}")
    ok("C) answered 200 with the existing CONFIRMED reservation", s == 200 and c["status"] == "CONFIRMED" and c["duplicate"])
    block("rows for this attendee and event", psql(f"SELECT r.status, count(*) FROM reservations r JOIN attendees a ON a.id=r.attendee_id WHERE a.student_code='{code}' AND r.event_id={ev} GROUP BY 1"))
    block("event state", state(ev))
    nrows = int(psql(f"SELECT count(*) FROM reservations WHERE event_id={ev}").splitlines()[2])
    cc = int(psql(f"SELECT confirmed_count FROM events WHERE id={ev}").splitlines()[2])
    ok("1 reservation row, confirmed_count 1, remaining 9", nrows == 1 and cc == 1)
    block("extra queue messages were produced by the repeats and ignored by the worker", grep(worker_log(), "decision=skipped") or "(no skipped lines found)")

def e3():
    start("e3_transaction_failure"); ev = 5; reset(ev); workers(1, FAULT_RATE=1, CLAIM_IDLE_MS=1000); code = "S10002"
    hdr("E3. Controlled failure inside the processing transaction", state(ev),
        "worker updates events AND reservations, then raises before COMMIT: PostgreSQL rolls both back, so the row stays PENDING and confirmed_count stays 0. After 5 failed deliveries the request is REJECTED PROCESSING_ERROR with the counter still 0. No partial state at any time.",
        "start worker with FAULT_RATE=1 (always raise after the two UPDATEs, before COMMIT) and CLAIM_IDLE_MS=1000; submit one request; inspect DB while the worker is failing and after it gives up; then restart a healthy worker and retry.")
    s, b = t.reserve(code, ev); rid = b["id"]; time.sleep(3)
    block("mid-failure (worker has attempted the UPDATEs and failed)", state(ev) + "\n" + psql(f"SELECT status, reason FROM reservations WHERE id='{rid}'"))
    ok("mid-failure: reservation still PENDING and counter still 0", status_of(rid) == "PENDING" and psql(f"SELECT confirmed_count FROM events WHERE id={ev}").splitlines()[2].strip() == "0")
    block("worker log: the failures", grep(worker_log(), "injected fault")[:900])
    block("redis pending-entries list (unacknowledged because commit never happened)", rcli("XPENDING", "reservation_requests", "processors"))
    ok("after max attempts the request is rejected as PROCESSING_ERROR", wait_status(rid, "REJECTED", 60))
    block("after the worker gave up", state(ev) + "\n" + psql(f"SELECT status, reason FROM reservations WHERE id='{rid}'"))
    ok("counter still 0, no seat consumed by failed work", psql(f"SELECT confirmed_count FROM events WHERE id={ev}").splitlines()[2].strip() == "0")
    workers(1); s2, b2 = t.reserve(code, ev)
    ok("healthy worker: retry by the same attendee is CONFIRMED", wait_status(b2["id"], "CONFIRMED", 30))
    block("after healthy retry", state(ev))

def e4():
    start("e4_invalid_input"); ev = 5; reset(ev); workers(1); t.reserve("S10003", ev); t.wait_settled()
    before = fingerprint()
    hdr("E4. Invalid input", state(ev) + f"\nfingerprint(all reservations + counters) = {before}",
        "unknown event 404, unknown attendee 404, malformed bodies 422 with useful details; fingerprint unchanged.",
        "send seven bad requests with raw HTTP; record each response; recompute the fingerprint.")
    def raw(body, ctype="application/json"):
        req = urllib.request.Request(t.BASE + "/reservations", data=body, method="POST", headers={"Content-Type": ctype})
        try:
            with urllib.request.urlopen(req, timeout=10) as r: return r.status, r.read().decode()
        except urllib.error.HTTPError as e: return e.code, e.read().decode()
    good = str(uuid.uuid4())
    cases = [("unknown event", b'{"student_code":"S10001","event_id":999}', 404), ("unknown attendee", b'{"student_code":"S99999","event_id":5}', 404),
             ("not JSON at all", b'this is not json', 422), ("empty object", b'{}', 422),
             ("wrong types", b'{"student_code":123,"event_id":"abc"}', 422), ("bad request_id", b'{"student_code":"S10001","event_id":5,"request_id":"nope"}', 422),
             ("negative event_id", b'{"student_code":"S10001","event_id":-4}', 422)]
    for name, body, want in cases:
        s, txt = raw(body); L(f"[{name}] HTTP {s}: {txt[:330]}"); ok(f"{name} -> {want}", s == want)
    after = fingerprint(); block("fingerprint after", after); ok("valid data unchanged by invalid requests", before == after)
    s, b = t.reserve("S10004", ev); ok("a valid request still works afterwards", s == 202 and wait_status(b["id"], "CONFIRMED", 20))

Q1 = """SELECT a.student_code, a.full_name, e.name AS event, r.status
FROM reservations r JOIN attendees a ON a.id = r.attendee_id JOIN events e ON e.id = r.event_id
WHERE e.campus = 'North Campus' AND r.status = 'CONFIRMED' ORDER BY e.name, a.student_code LIMIT 8;"""
Q2 = """SELECT e.name, e.capacity, count(*) FILTER (WHERE r.status='CONFIRMED') AS confirmed, count(*) FILTER (WHERE r.status='PENDING') AS pending,
       count(*) FILTER (WHERE r.status='REJECTED') AS rejected, round(100.0*count(*) FILTER (WHERE r.status='CONFIRMED')/e.capacity,1) AS pct_full
FROM events e LEFT JOIN reservations r ON r.event_id = e.id GROUP BY e.id ORDER BY e.id;"""
Q3 = """SELECT f.campus, count(*) AS events, sum(f.capacity) AS seats, sum(f.confirmed_count) AS confirmed
FROM (SELECT * FROM frag.events_north UNION ALL SELECT * FROM frag.events_south UNION ALL SELECT * FROM frag.events_testlab) f
GROUP BY f.campus ORDER BY f.campus;"""

def e7():
    start("e7_fragmentation")
    hdr("E7. Horizontal fragmentation of events by campus (local logical fragmentation)", psql("SELECT campus, count(*) FROM public.events GROUP BY campus ORDER BY campus"),
        "three fragments, pairwise disjoint, together equal to events, and exactly reconstructable.", "run db/experiments/fragmentation.sql, then test the three properties and run local and cross-campus queries.")
    block("build", psql(file="db/experiments/fragmentation.sql")[-300:])
    block("fragment sizes", psql("SELECT 'north' f, count(*) FROM frag.events_north UNION ALL SELECT 'south', count(*) FROM frag.events_south UNION ALL SELECT 'testlab', count(*) FROM frag.events_testlab"))
    dis = psql("SELECT count(*) FROM (SELECT id FROM frag.events_all GROUP BY id HAVING count(*) > 1) x").splitlines()[2].strip()
    block("DISJOINT: ids that appear in more than one fragment", dis); ok("disjoint", dis == "0")
    tot = psql("SELECT (SELECT count(*) FROM public.events) AS base, (SELECT count(*) FROM frag.events_all) AS fragments")
    block("COMPLETE: row counts", tot)
    miss = psql("SELECT (SELECT count(*) FROM (SELECT * FROM public.events EXCEPT SELECT * FROM frag.events_all) a) AS in_base_not_in_fragments, (SELECT count(*) FROM (SELECT * FROM frag.events_all EXCEPT SELECT * FROM public.events) b) AS in_fragments_not_in_base")
    block("RECONSTRUCTABLE: events EXCEPT union, both directions (must be 0 and 0)", miss); ok("complete and reconstructable", re.search(r"\|\s*0\s*\|\s*0\s*$|\n\s*0\s*\|\s*0", miss) is not None)
    block("routing: campus -> fragment (catalog)", psql("SELECT campus, frag.fragment_of(campus) AS fragment, host FROM frag.catalog ORDER BY campus"))
    block("campus-specific query (touches only frag.events_north)", psql("SELECT id, name, capacity FROM frag.events_north ORDER BY id"))
    block("EXPLAIN of the campus-specific query", psql("EXPLAIN SELECT name FROM frag.events_north WHERE campus='North Campus'"))
    block("cross-campus query (reads all fragments)", psql(Q3))
    block("insert into the wrong fragment is refused by the predicate",
          psql("INSERT INTO frag.events_south (id,name,campus,capacity) VALUES (900,'Wrong place','North Campus',5)"))

def e5():
    start("e5_queries"); psql(file="db/experiments/fragmentation.sql")
    hdr("E5. Query processing: three useful queries", psql("SELECT (SELECT count(*) FROM events) events,(SELECT count(*) FROM attendees) attendees,(SELECT count(*) FROM reservations) reservations"),
        "Q1 lists confirmed North Campus attendees, Q2 reports fill per event, Q3 combines the three campus fragments.", "run each query against the current data (after E1-E4).")
    for n, q in (("Q1 filter + join", Q1), ("Q2 aggregate report", Q2), ("Q3 combines campus fragments", Q3)):
        block(n, q); L(psql(q))
    block("Q1 plan (EXPLAIN)", psql("EXPLAIN " + Q1.rstrip(";")))

def e6():
    start("e6_index"); name = "fanfest_scale"
    psql(f"DROP DATABASE IF EXISTS {name}", db="postgres"); psql(f"CREATE DATABASE {name}", db="postgres")
    psql(file="db/init/01_schema.sql", db=name); t0 = time.time(); psql(file="db/experiments/scale_data.sql", db=name)
    q = "SELECT r.id, r.status, e.name FROM reservations r JOIN attendees a ON a.id=r.attendee_id JOIN events e ON e.id=r.event_id WHERE a.student_code='S25000'"
    hdr("E6. Index evaluation on generated fictional data (separate database fanfest_scale)",
        psql("SELECT (SELECT count(*) FROM attendees) attendees,(SELECT count(*) FROM events) events,(SELECT count(*) FROM reservations) reservations", db=name) + f"\n(load took {time.time()-t0:.1f}s)\n" + psql("SELECT indexname FROM pg_indexes WHERE tablename='reservations'", db=name),
        "the status page's lookup 'all reservations for one student' has no index whose FIRST column is attendee_id (the partial unique index leads with event_id), so PostgreSQL must scan all 400,000 reservation rows. An index on reservations(attendee_id) should switch it to an index/bitmap scan and cut time by well over 10x.",
        "EXPLAIN (ANALYZE, BUFFERS) the query twice (second run = warm cache), CREATE INDEX reservations_attendee_idx, ANALYZE, EXPLAIN again twice.")
    block("query", q)
    ex = f"EXPLAIN (ANALYZE, BUFFERS) {q}"
    psql(ex, db=name); before = psql(ex, db=name); block("BEFORE index", before)
    block("create index", psql("CREATE INDEX reservations_attendee_idx ON reservations (attendee_id); ANALYZE reservations;", db=name))
    psql(ex, db=name); after = psql(ex, db=name); block("AFTER index", after)
    tm = lambda s: float(re.search(r"Execution Time: ([\d.]+)", s).group(1))
    b, a = tm(before), tm(after); L(f"RESULT: execution time {b:.2f} ms -> {a:.2f} ms ({b/a:.1f}x)")
    block("sizes", psql("SELECT pg_size_pretty(pg_relation_size('reservations')) AS table_size, pg_size_pretty(pg_relation_size('reservations_attendee_idx')) AS new_index_size", db=name))
    ok("index used after creation", "reservations_attendee_idx" in after); ok("faster after index", a < b)

def e9():
    start("e9_recovery"); ev = 5; reset(ev); workers(0)
    hdr("E9. Recovery: processor down with work waiting, redelivery, and commit vs acknowledgment", state(ev),
        "(a) with the worker stopped, 12 requests stay PENDING (202) and wait in the Redis stream; (b) on restart all 12 are decided: 10 CONFIRMED, 2 REJECTED; (c) a message re-delivered after processing is skipped and changes nothing; (d) if the worker dies AFTER commit but BEFORE ack, the message stays pending, is redelivered, is skipped, and is then acknowledged, with the seat counted once.",
        "stop worker; submit 12 requests; inspect; start worker; inspect. Then XADD a duplicate message for a decided reservation. Then use CRASH_BEFORE_ACK=1 to kill the worker between COMMIT and XACK, and restart it.")
    with ThreadPoolExecutor(12) as ex: res = list(ex.map(lambda c: t.reserve(c, ev), t.CODES[:12]))
    block("(a) responses while worker is down", dict(Counter(s for s, _ in res)))
    time.sleep(5); block("(a) DB after 5 s with no worker", state(ev)); block("(a) stream length / group", rcli("XLEN", "reservation_requests") + "\n" + rcli("XINFO", "GROUPS", "reservation_requests").replace("\n", " ")[:300])
    ok("(a) all 12 PENDING, no seat consumed", val(f"SELECT count(*) FROM reservations WHERE event_id={ev} AND status='PENDING'") == "12" and val(f"SELECT confirmed_count FROM events WHERE id={ev}") == "0")
    workers(1)
    ok("(b) worker restart drains the backlog", t.wait_settled(60)); block("(b) after restart", state(ev))
    ok("(b) 10 confirmed, 2 rejected, counter 10", val(f"SELECT confirmed_count FROM events WHERE id={ev}") == "10" and val(f"SELECT count(*) FROM reservations WHERE event_id={ev} AND status='REJECTED'") == "2")
    rid, rq = psql(f"SELECT id, request_id FROM reservations WHERE event_id={ev} AND status='CONFIRMED' LIMIT 1").splitlines()[2].replace(" ", "").split("|")
    snap = psql(f"SELECT updated_at FROM reservations WHERE id='{rid}'")
    L("(c) re-deliver an already processed message:", rcli("XADD", "reservation_requests", "*", "v", "1", "reservation_id", rid, "request_id", rq, "enqueued_at", "manual-redelivery")); time.sleep(4)
    block("(c) worker log for that reservation", grep(worker_log(), rid[:8]))
    ok("(c) redelivery was skipped", "decision=skipped" in grep(worker_log(), rid)); ok("(c) updated_at and counter unchanged", snap == psql(f"SELECT updated_at FROM reservations WHERE id='{rid}'") and psql(f"SELECT confirmed_count FROM events WHERE id={ev}").splitlines()[2].strip() == "10")
    reset(ev); workers(1, CRASH_BEFORE_ACK=1, CLAIM_IDLE_MS=1000)
    block("(d) pending entries before", rcli("XPENDING", "reservation_requests", "processors"))
    s, b = t.reserve("S10013", ev); end = time.time() + 20
    while time.time() < end and status_of(b["id"]) != "CONFIRMED": time.sleep(0.3)
    time.sleep(1); block("(d) after the crash: DB state (commit happened)", state(ev) + "\n" + psql(f"SELECT status FROM reservations WHERE id='{b['id']}'"))
    block("(d) after the crash: unacknowledged message still pending in Redis", rcli("XPENDING", "reservation_requests", "processors"))
    ok("(d) committed but not acknowledged", status_of(b["id"]) == "CONFIRMED" and not rcli("XPENDING", "reservation_requests", "processors").startswith("0"))
    block("(d) worker log for this reservation", grep(worker_log(), "TEST HOOK|" + b["id"]))
    if MODE == "native": workers(1, CRASH_BEFORE_ACK=1, CLAIM_IDLE_MS=1000)   # docker's restart policy does this by itself
    end = time.time() + 30
    while time.time() < end and not rcli("XPENDING", "reservation_requests", "processors").startswith("0"): time.sleep(1)
    block("(d) after restart: pending entries", rcli("XPENDING", "reservation_requests", "processors")); block("(d) final state", state(ev)); block("(d) worker log for this reservation (after restart)", grep(worker_log(), b["id"]))
    ok("(d) message redelivered, skipped, acknowledged", rcli("XPENDING", "reservation_requests", "processors").startswith("0"))
    ok("(d) seat counted exactly once", psql(f"SELECT confirmed_count FROM events WHERE id={ev}").splitlines()[2].strip() == "1")
    workers(1)

ALL = {"e7": e7, "e1": e1, "e2": e2, "e3": e3, "e4": e4, "e5": e5, "e6": e6, "e9": e9}
if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    for k in (ALL if which == "all" else [which]): ALL[k]()
    print("\nFAILED CHECKS:", FAILS or "none"); sys.exit(1 if FAILS else 0)
