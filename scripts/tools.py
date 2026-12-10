#!/usr/bin/env python3
"""Demo + test driver (stdlib only).  python scripts/tools.py <demo|concurrency|restart|outage|report>"""
import json, sys, time, uuid, subprocess, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor
BASE = "http://localhost:8000/api"
NS = uuid.UUID("12345678-1234-5678-1234-567812345678")
CODES = [f"S{10001+i}" for i in range(24)]

def call(method, path, body=None):
    req = urllib.request.Request(BASE + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r: return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e: return e.code, json.loads(e.read() or b"{}")
    except Exception as e: return 0, {"error": str(e)}

def events(): return {e["name"]: e for e in call("GET", "/events")[1]}
def ev(prefix): return next(e for n, e in events().items() if n.startswith(prefix))
def reserve(code, event_id, request_id=None):
    return call("POST", "/reservations", {"student_code": code, "event_id": event_id, "request_id": str(request_id or uuid.uuid4())})
def wait_settled(timeout=60):
    end = time.time() + timeout
    while time.time() < end:
        if all(e["pending"] == 0 for e in call("GET", "/events")[1]): return True
        time.sleep(0.5)
    return False
def check(label, ok): print(("PASS " if ok else "FAIL ") + label); return ok
def report():
    s, r = call("GET", "/report")
    for e in r["events"]:
        print(f'  {e["name"][:48]:48} cap={e["capacity"]:3} confirmed={e["confirmed_rows"]:3} pending={e["pending"]:2} rejected={e["rejected"]:2} ok={e["consistent"]}')
    return r

def demo():
    f, h, w = ev("San Francisco").get("id"), ev("Miami").get("id"), ev("WWE").get("id")
    print("-- invalid requests (must change nothing)")
    check("bad student id format -> 422", reserve("BOGUS", f)[0] == 422)
    check("unknown attendee -> 404", reserve("S99999", f)[0] == 404)
    check("unknown event -> 404", reserve("S10001", 999)[0] == 404)
    check("event_id=0 -> 422", reserve("S10001", 0)[0] == 422)
    print("-- successful + duplicate requests (deterministic request ids make reruns idempotent)")
    rid = lambda c, e: uuid.uuid5(NS, f"{c}:{e}")
    s1, b1 = reserve("S10001", f, rid("S10001", f)); s2, b2 = reserve("S10001", f, rid("S10001", f))
    check("same request_id twice -> same reservation", b1["id"] == b2["id"] and b2["duplicate"])
    s3, b3 = reserve("S10001", f)  # different request id, same attendee+event
    check("new request_id, same attendee+event -> same reservation", b3["id"] == b1["id"] and b3["duplicate"])
    for c in CODES[:12]: reserve(c, f, rid(c, f))
    for c in CODES[:10]: reserve(c, h, rid(c, h))
    print("-- fill the 16-seat WWE event with 24 attendees")
    with ThreadPoolExecutor(12) as ex: list(ex.map(lambda c: reserve(c, w, rid(c, w)), CODES))
    check("all requests settled", wait_settled())
    r = report()
    wwe = next(e for e in r["events"] if e["name"].startswith("WWE"))
    check("WWE: exactly 16 confirmed, 8 rejected", (wwe["confirmed_rows"], wwe["rejected"]) == (16, 8))
    check("all events consistent", r["all_consistent"])

def concurrency():
    fx = ev("TEST FIXTURE: Concurrency"); cap = fx["capacity"]
    jobs = [(c, uuid.uuid4()) for c in CODES for _ in range(3)]  # 72 simultaneous requests, 3 per attendee
    with ThreadPoolExecutor(36) as ex: list(ex.map(lambda j: reserve(j[0], fx["id"], j[1]), jobs))
    check("settled", wait_settled())
    rows = call("GET", f"/reservations?event_id={fx['id']}&status=CONFIRMED")[1]
    check(f"confirmed == capacity ({len(rows)}/{cap})", len(rows) == cap)
    check("no attendee confirmed twice", len({r['student_code'] for r in rows}) == len(rows))
    check("report consistent", report()["all_consistent"])

def trace():
    """One request, end to end, with timings. Usage: tools.py trace [STUDENT_CODE]"""
    code = sys.argv[2] if len(sys.argv) > 2 else "S10024"
    e = ev("Miami"); rq = uuid.uuid4(); t0 = time.time()
    print(f"request_id={rq}")
    s, b = reserve(code, e["id"], rq)
    print(f"[{(time.time()-t0)*1000:6.0f} ms] POST /api/reservations -> HTTP {s} status={b.get('status')} reservation_id={b.get('id')}")
    last = b.get("status")
    while last == "PENDING" and time.time() - t0 < 30:
        time.sleep(0.05); g = call("GET", f"/reservations/{b['id']}")[1]; last = g["status"]
    print(f"[{(time.time()-t0)*1000:6.0f} ms] GET  /api/reservations/{{id}} -> status={last} reason={g.get('reason')}")
    print(json.dumps(g, indent=2))

def snapshot(): return sorted((r["student_code"], r["event_name"]) for r in call("GET", "/reservations?status=CONFIRMED")[1])
def sh(*a): subprocess.run(a, check=True)
def wait_health(timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        if call("GET", "/health")[0] == 200: return True
        time.sleep(1)
    return False

def restart():
    base = snapshot(); print(f"{len(base)} confirmed reservations before")
    for label, cmd in [("restart api+worker", ["docker", "compose", "restart", "api", "worker"]),
                       ("restart postgres", ["docker", "compose", "restart", "postgres"]),
                       ("restart redis", ["docker", "compose", "restart", "redis"]),
                       ("down + up (volumes kept)", None)]:
        if cmd: sh(*cmd)
        else: sh("docker", "compose", "down"); sh("docker", "compose", "up", "-d")
        check(f"{label}: healthy again", wait_health()); time.sleep(2)
        check(f"{label}: confirmed records unchanged", snapshot() == base)

def outage():
    ob = ev("TEST FIXTURE: Outage")["id"]
    def settle(rid, want, t=60):
        end = time.time() + t
        while time.time() < end:
            st = call("GET", f"/reservations/{rid}")[1].get("status")
            if st == want: return True
            time.sleep(1)
        return False
    print("-- Redis down"); sh("docker", "compose", "stop", "redis")
    s, b = reserve("S10001", ob)
    check("API answers 503 and never says CONFIRMED", s == 503 and b["status"] == "PENDING")
    sh("docker", "compose", "start", "redis"); check("recovers: sweeper re-queues -> CONFIRMED", settle(b["id"], "CONFIRMED"))
    print("-- Worker down"); sh("docker", "compose", "stop", "worker")
    s, b = reserve("S10002", ob); time.sleep(3)
    check("stays PENDING while worker is down", s == 202 and call("GET", f"/reservations/{b['id']}")[1]["status"] == "PENDING")
    sh("docker", "compose", "start", "worker"); check("worker back -> CONFIRMED", settle(b["id"], "CONFIRMED"))
    print("-- Postgres down"); sh("docker", "compose", "stop", "postgres")
    s, b = reserve("S10003", ob); check("API answers 503, no reservation reported", s == 503 and "id" not in b)
    sh("docker", "compose", "start", "postgres"); wait_health()
    check("no ghost reservation was created", call("GET", "/reservations?student_code=S10003")[1] == [])
    check("report consistent", report()["all_consistent"])

if __name__ == "__main__":
    {"demo": demo, "concurrency": concurrency, "restart": restart, "outage": outage, "trace": trace, "report": report}[sys.argv[1]]()
