#!/usr/bin/env python3
"""Final-milestone experiments: persistence/restarts, Redis replication, incident investigation, client screenshots.
Usage: python scripts/final_experiments.py <persistence|replication|incident|shots|all>
Logs: docs/experiment-logs/p1_persistence.log, p2_replication.log, p3_incident.log. Screenshots: docs/screenshots/.
Default mode drives Docker Compose; FANFEST_MODE=native drives local processes (development environment without Docker)."""
import os, re, sys, time, calendar, pathlib, subprocess
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import experiments as E
from experiments import L, ok, block, psql, val, rcli, workers, state, status_of, wait_status, grep, hdr, reset, MODE, ROOT, t

PYBIN = os.getenv("WORKER_PYTHON", sys.executable)
APILOG, REDIS_DIR = pathlib.Path("/tmp/fanfest_api.log"), "/tmp/fanfest_redis"
BASE_URL = "http://localhost:8000"

def sh(*a):
    p = subprocess.run(list(a), capture_output=True, text=True, cwd=ROOT); return (p.stdout + p.stderr).strip()

# ---------------- service control (docker or native) ----------------
def redis_pid():
    m = re.search(r"process_id:(\d+)", sh("redis-cli", "INFO", "server")); return int(m.group(1)) if m else None
def ctl(action, name):
    """action: stop | start | restart | kill   name: api | worker | postgres | redis"""
    if MODE == "docker":
        sh("docker", "compose", {"kill": "kill", "stop": "stop", "start": "up" if action == "start" else "start", "restart": "restart"}[action],
           *(["-d"] if action == "start" else []), name)
    elif name == "worker":
        if action in ("stop", "restart", "kill"): workers(0)
        if action in ("start", "restart"): workers(1)
    elif name == "postgres":
        sh("service", "postgresql", "stop" if action in ("stop", "kill") else action)
    elif name == "redis":
        if action in ("stop", "restart"): sh("redis-cli", "shutdown")
        if action == "kill" and redis_pid(): os.kill(redis_pid(), 9)
        if action in ("start", "restart"):
            os.makedirs(REDIS_DIR, exist_ok=True)   # same settings as docker-compose.yml: AOF on, fsync every second
            sh("redis-server", "--port", "6379", "--daemonize", "yes", "--appendonly", "yes", "--appendfsync", "everysec", "--dir", REDIS_DIR, "--logfile", f"{REDIS_DIR}/redis.log")
    elif name == "api":
        if action in ("stop", "restart", "kill"): sh("pkill", "-f", "[u]vicorn app.main")
        if action in ("start", "restart"):
            subprocess.Popen([PYBIN, "-m", "uvicorn", "app.main:app", "--port", "8000"], cwd=ROOT / "api", env={**os.environ, **E.NATIVE_ENV},
                             stdout=open(APILOG, "a"), stderr=subprocess.STDOUT, start_new_session=True)
    time.sleep(1.5)
def api_log():
    return sh("docker", "compose", "logs", "api", "--since", "15m") if MODE == "docker" else (APILOG.read_text() if APILOG.exists() else "")

def unread():
    """messages in the stream that the consumer group has not yet been given (entries after last-delivered-id)"""
    m = re.search(r"last-delivered-id\s+(\S+)", rcli("XINFO", "GROUPS", "reservation_requests").replace("\n", " "))
    return len(re.findall(r"^\d{13}-\d+$", rcli("XRANGE", "reservation_requests", f"({m.group(1)}", "+"), re.M)) if m else -1

# ---------------- P1: persistence ----------------
def persistence():
    E.start("p1_persistence")
    if MODE == "native": ctl("restart", "redis"); ctl("restart", "api"); t.wait_health(30)
    workers(1)
    if not t.snapshot(): t.demo()
    base = t.snapshot(); fp0 = E.fingerprint()
    hdr("P1. Persistence: controlled restarts of API, processor, PostgreSQL and Redis",
        f"{len(base)} confirmed reservations (all events); fingerprint of all reservations + counters = {fp0[:16]}...\nRedis config in use: appendonly yes, appendfsync everysec (docker-compose.yml)",
        "after each restart the confirmed list is byte-for-byte identical; Redis keeps its stream, consumer group and unread messages across a graceful restart; a Redis data loss leaves PENDING rows in PostgreSQL that the sweeper re-queues.",
        "restart each component in turn and compare the confirmed list; then test Redis separately with waiting messages, a hard kill, and a simulated total loss (FLUSHALL).")
    for label, name, how in (("restart API", "api", "restart"), ("restart processor", "worker", "restart"), ("restart PostgreSQL", "postgres", "restart"), ("restart Redis (graceful)", "redis", "restart")):
        L(f"-- {label}"); ctl(how, name)
        ok(f"{label}: system healthy again", t.wait_health(90)); time.sleep(2)
        if name == "postgres":   # a stale pooled connection may fail once; record it honestly
            probe = [t.call("GET", "/events")[0] for _ in range(3)]; L("first API calls after PostgreSQL restart (HTTP):", probe)
        ok(f"{label}: all {len(base)} confirmed records unchanged", t.snapshot() == base)
        ok(f"{label}: fingerprint unchanged", E.fingerprint() == fp0)
    # --- Redis details
    L("== Redis: what survives a restart")
    workers(0); reset(5); ids = [t.reserve(c, 5)[1]["id"] for c in t.CODES[:3]]
    u0 = unread(); block("3 requests accepted while no worker runs: stream length / group / unread messages", rcli("XLEN", "reservation_requests") + "\n" + rcli("XINFO", "GROUPS", "reservation_requests").replace("\n", " ") + f"\nunread (after last-delivered-id): {u0}")
    ctl("restart", "redis"); t.wait_health(60)
    u1 = unread(); block("after graceful Redis restart: stream length / group / unread messages", rcli("XLEN", "reservation_requests") + "\n" + rcli("XINFO", "GROUPS", "reservation_requests").replace("\n", " ") + f"\nunread (after last-delivered-id): {u1}")
    ok("stream, consumer group and the 3 waiting messages survived the restart", u0 == u1 == 3)
    workers(1); ok("waiting requests processed after restart", t.wait_settled(60)); block("event 5", state(5))
    L("== Redis hard kill (SIGKILL / docker kill) immediately after a request is accepted")
    workers(0); reset(5); s, b = t.reserve("S10004", 5); n1 = int(rcli("XLEN", "reservation_requests") or 0)
    ctl("kill", "redis"); ctl("start", "redis"); time.sleep(2); n2 = int(rcli("XLEN", "reservation_requests") or 0)
    L(f"stream length right after the request: {n1}; after hard kill + restart: {n2} ->", "message retained" if n2 >= n1 else f"{n1-n2} entr{'y' if n1-n2==1 else 'ies'} LOST from Redis", "| PostgreSQL status:", status_of(b["id"]))
    workers(1); ok("request completed after hard kill", wait_status(b["id"], "CONFIRMED", 90))
    L("== Simulated TOTAL Redis data loss (FLUSHALL = empty volume): PostgreSQL says PENDING, Redis knows nothing")
    workers(0); reset(5); s, b = t.reserve("S10005", 5); rcli("FLUSHALL")
    L("stream length now:", rcli("XLEN", "reservation_requests"), "| DB status:", status_of(b["id"]), "(PENDING in PostgreSQL, absent from Redis)")
    t0 = time.time(); workers(1)
    ok("reconciled: sweeper re-queued the PENDING row and it was confirmed", wait_status(b["id"], "CONFIRMED", 90)); L(f"time from worker start to CONFIRMED: {time.time()-t0:.0f} s (sweeper runs every 10 s, re-queues rows PENDING > 20 s)")
    block("worker log excerpt", grep(E.worker_log(), "re-queued|" + b["id"][:8])[:600])
    now = t.snapshot(); ok("every originally confirmed record is still confirmed", set(base) <= set(now))
    ok("integrity report consistent", t.call("GET", "/report")[1]["all_consistent"])

# ---------------- P2: Redis replication (temporary primary + replica) ----------------
RPORT = {"primary": 6390, "replica": 6391}
def rrc(role, *a, auth=None):
    extra = ["-a", auth, "--no-auth-warning"] if auth else []
    if MODE == "docker":
        return sh("docker", "compose", "-p", "fanfest-repl", "-f", "docker-compose.replication.yml", "exec", "-T", f"redis-{role}", "redis-cli", *extra, *a)
    return sh("redis-cli", "-p", str(RPORT[role]), *extra, *a)
def rinfo(role, auth=None):
    out = rrc(role, "INFO", "replication", auth=auth); keys = ("role", "master_link_status", "master_last_io_seconds_ago", "master_link_down_since_seconds", "master_repl_offset", "slave_repl_offset")
    return ", ".join(f"{k}={m.group(1).strip()}" for k in keys for m in [re.search(rf"^{k}:(.*)$", out, re.M)] if m)
def roff(role, key, auth=None):
    m = re.search(rf"^{key}:(\d+)", rrc(role, "INFO", "replication", auth=auth), re.M); return int(m.group(1)) if m else -1
def native_redis(role, replicaof=None):
    d = f"/tmp/repl_{role}"; os.makedirs(d, exist_ok=True)
    cmd = ["redis-server", "--port", str(RPORT[role]), "--daemonize", "yes", "--dir", d, "--save", "", "--pidfile", f"{d}/pid", "--logfile", f"{d}/log"]
    cmd += ["--appendonly", "yes", "--appendfsync", "everysec"] if role == "primary" else ["--appendonly", "no"]
    if replicaof: cmd += ["--replicaof", "127.0.0.1", str(replicaof)]
    sh(*cmd); time.sleep(1.5)
def wait_link(role, status, auth=None, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        if f"master_link_status={status}" in rinfo(role, auth=auth): return True
        time.sleep(0.5)
    return False
def replication():
    E.start("p2_replication")
    if MODE == "docker": sh("docker", "compose", "-p", "fanfest-repl", "-f", "docker-compose.replication.yml", "down", "-v")
    else:
        for r in RPORT: sh("redis-cli", "-p", str(RPORT[r]), "shutdown", "nosave")
        sh("rm", "-rf", "/tmp/repl_primary", "/tmp/repl_replica")
    hdr("P2. Bounded Redis replication experiment (temporary primary + one asynchronous replica, labelled test data only)",
        "no experiment instances running; the application's own Redis and PostgreSQL are not touched",
        "writes appear on the replica within milliseconds while the link is up; once the connection is interrupted the replica keeps serving OLD data (stale reads); writes made to the primary during the interruption are missing on the replica, and if the primary is lost they are lost with it unless its own AOF file survives.",
        "start primary+replica; write REPL_TEST:* data; check the replica; interrupt the replication connection (set a password on the primary, kill the replica's connection: the replica cannot re-authenticate); write more; compare offsets; kill the primary; inspect the replica; promote it; restart the old primary; observe what resync does.")
    if MODE == "docker": sh("docker", "compose", "-p", "fanfest-repl", "-f", "docker-compose.replication.yml", "up", "-d"); time.sleep(4)
    else: native_redis("primary"); native_redis("replica", replicaof=RPORT["primary"])
    ok("replica linked to primary", wait_link("replica", "up"))
    block("primary", rinfo("primary")); block("replica", rinfo("replica"))
    rrc("primary", "SET", "REPL_TEST:sentinel", "initial sync check"); end = time.time() + 20      # the primary delays the first full sync (repl-diskless-sync-delay)
    while time.time() < end and rrc("replica", "GET", "REPL_TEST:sentinel") == "": time.sleep(0.2)
    ok("initial full sync finished (sentinel visible on replica)", rrc("replica", "GET", "REPL_TEST:sentinel") != "")
    for i in (1, 2, 3): rrc("primary", "SET", f"REPL_TEST:before:{i}", f"TEST DATA written while the link was UP ({i})")
    rrc("primary", "XADD", "REPL_TEST:stream", "*", "note", "before-partition"); tw = time.time()
    while time.time() - tw < 5 and rrc("replica", "XLEN", "REPL_TEST:stream") != "1": time.sleep(0.005)
    block("replication delay: time for the last write to become visible on the replica (includes redis-cli process start)", f"{(time.time()-tw)*1000:.0f} ms")
    block("WAIT 1 1000 on primary (returns number of replicas that acknowledged)", rrc("primary", "WAIT", "1", "1000"))
    block("replica reads (link up)", rrc("replica", "MGET", "REPL_TEST:before:1", "REPL_TEST:before:2", "REPL_TEST:before:3") + "\nstream length on replica: " + rrc("replica", "XLEN", "REPL_TEST:stream"))
    ok("replica has all 3 keys and the stream entry", rrc("replica", "XLEN", "REPL_TEST:stream") == "1" and "TEST DATA" in rrc("replica", "GET", "REPL_TEST:before:3"))
    block("offsets with link up (equal = no lag)", f"primary master_repl_offset={roff('primary','master_repl_offset')}  replica slave_repl_offset={roff('replica','slave_repl_offset')}")
    L("== Interrupt the replication connection (primary stays up)")
    rrc("primary", "CONFIG", "SET", "requirepass", "labpass"); rrc("primary", "CLIENT", "KILL", "TYPE", "replica", auth="labpass")
    ok("replication link is DOWN on the replica", wait_link("replica", "down", timeout=20)); block("replica status", rinfo("replica"))
    for i in (1, 2, 3): rrc("primary", "SET", f"REPL_TEST:after_partition:{i}", f"RECENT WRITE during interruption ({i})", auth="labpass")
    rrc("primary", "XADD", "REPL_TEST:stream", "*", "note", "after-partition", auth="labpass")
    block("WAIT 1 500 on primary (0 = no replica acknowledged: the writer can know)", rrc("primary", "WAIT", "1", "500", auth="labpass"))
    pm, ps = roff("primary", "master_repl_offset", auth="labpass"), roff("replica", "slave_repl_offset")
    block("LAG: bytes of replication stream the replica is missing", f"primary offset={pm}  replica offset={ps}  behind by {pm-ps} bytes")
    block("STALE READ: replica still answers, with old data", "after_partition:1 on PRIMARY -> " + rrc("primary", "GET", "REPL_TEST:after_partition:1", auth="labpass") +
          "\nafter_partition:1 on REPLICA -> " + (rrc("replica", "GET", "REPL_TEST:after_partition:1") or "(nil)") + "\nstream length primary/replica: " + rrc("primary", "XLEN", "REPL_TEST:stream", auth="labpass") + " / " + rrc("replica", "XLEN", "REPL_TEST:stream"))
    ok("replica is stale (missing the recent write)", rrc("replica", "GET", "REPL_TEST:after_partition:1") == "")
    L("== Lose the primary")
    if MODE == "docker": sh("docker", "compose", "-p", "fanfest-repl", "-f", "docker-compose.replication.yml", "kill", "redis-primary")
    else: os.kill(int(open("/tmp/repl_primary/pid").read()), 9)
    time.sleep(1.5); block("replica after primary is gone", rinfo("replica"))
    block("replica still readable: 'before' data present, 'after_partition' data absent", rrc("replica", "MGET", "REPL_TEST:before:3", "REPL_TEST:after_partition:1"))
    L("== Manual promotion (no automatic failover was configured)"); rrc("replica", "REPLICAOF", "NO", "ONE"); block("replica is now", rinfo("replica"))
    ok("recent writes are missing from the promoted replica", rrc("replica", "EXISTS", "REPL_TEST:after_partition:1") == "0")
    L("== Old primary comes back (its AOF file is still on disk)")
    if MODE == "docker": sh("docker", "compose", "-p", "fanfest-repl", "-f", "docker-compose.replication.yml", "start", "redis-primary"); time.sleep(3)
    else: native_redis("primary")
    block("old primary, own data", "after_partition:1 -> " + rrc("primary", "GET", "REPL_TEST:after_partition:1"))
    ok("AOF persistence kept the recent write on the old primary", "RECENT WRITE" in rrc("primary", "GET", "REPL_TEST:after_partition:1"))
    L("== Rejoin the old primary as a replica of the promoted node (what a naive failover would do)")
    rrc("primary", "REPLICAOF", *(["redis-replica", "6379"] if MODE == "docker" else ["127.0.0.1", str(RPORT["replica"])])); wait_link("primary", "up", timeout=20); time.sleep(1)
    block("old primary after resync", "after_partition:1 -> " + (rrc("primary", "GET", "REPL_TEST:after_partition:1") or "(nil)") + "\n" + rinfo("primary"))
    ok("resync overwrote the only surviving copy of the recent writes", rrc("primary", "EXISTS", "REPL_TEST:after_partition:1") == "0")
    if MODE == "docker": sh("docker", "compose", "-p", "fanfest-repl", "-f", "docker-compose.replication.yml", "down", "-v")
    else:
        for r in RPORT: sh("redis-cli", "-p", str(RPORT[r]), "shutdown", "nosave")

# ---------------- P3: incident (Ric Flair processing interruption) ----------------
TS = re.compile(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),(\d{3})")
def epoch(line):
    m = TS.search(line); return calendar.timegm(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")) * 1000 + int(m.group(2)) if m else None
def timeline(request_id, rid):
    ev = []
    for src, text in (("API   ", api_log()), ("WORKER", E.worker_log())):
        for ln in text.splitlines():
            e = epoch(ln)
            if e and (request_id in ln or rid in ln or ("TEST HOOK" in ln and src == "WORKER")):
                msg = re.sub(r"^.*?(api|worker) ", "", ln, count=1).replace(request_id, "<req>").replace(rid, "<res>")
                ev.append((e, src, msg.strip()))
                m = re.search(r"msg=(\d+)-\d+", ln)
                if m and src == "WORKER" and "decision=CONFIRMED" in ln: ev.append((int(m.group(1)), "REDIS ", "stream entry created (XADD) " + m.group(0)))
    row = val(f"SELECT (extract(epoch from created_at)*1000)::bigint, (extract(epoch from updated_at)*1000)::bigint, status FROM reservations WHERE id='{rid}'").split("|")
    ev += [(int(row[0]), "PGSQL ", "row INSERTED status=PENDING"), (int(row[1]), "PGSQL ", f"row COMMITTED status={row[2]} (updated_at)")]
    ev.sort(); t0 = ev[0][0]
    return "\n".join(f"+{e-t0:6d} ms  {s}  {m}" for e, s, m in ev)
def consumers():
    raw = rcli("XINFO", "CONSUMERS", "reservation_requests", "processors").split("\n")
    out, cur = [], {}
    for i in range(0, len(raw) - 1, 2):
        cur[raw[i].strip()] = raw[i + 1].strip()
        if raw[i].strip() == "inactive" or ("idle" in cur and "pending" in cur and len(cur) >= 3 and raw[i].strip() in ("idle", "inactive")):
            if raw[i].strip() == "inactive": out.append(cur); cur = {}
    if cur: out.append(cur)
    return out
def incident_run(label, prune_ms, cycles=3):
    L(f"\n##### {label}: PRUNE_IDLE_MS={prune_ms}")
    workers(0); rcli("DEL", "reservation_requests"); reset(5)
    arm = dict(fresh_logs=False, PRUNE_IDLE_MS=prune_ms, CLAIM_IDLE_MS=1000, CRASH_BEFORE_ACK=1)
    for i, code in enumerate(t.CODES[10:10 + cycles]):
        workers(1, **arm); rcli("DEL", "hook:crash_before_ack")
        s, b = t.reserve(code, 5); rid, rq = b["id"], b["request_id"]
        end = time.time() + 20
        while time.time() < end and "CRASH" not in grep(E.worker_log(), rid) + ("CRASH" if rcli("XPENDING", "reservation_requests", "processors").split("\n")[0] == "1" and status_of(rid) == "CONFIRMED" else ""): time.sleep(0.3)
        if i == 0:
            block("1. CLIENT view right after the crash (message still unacknowledged)", f"GET /api/reservations/<id> -> status={status_of(rid)}")
            s2, b2 = t.reserve(code, 5); block("2. CLIENT repeats the request with a NEW request_id", f"HTTP {s2} status={b2['status']} duplicate={b2['duplicate']} same reservation id={b2['id']==rid}")
            block("3. REDIS pending-entries list (XPENDING): message delivered but never acknowledged", rcli("XPENDING", "reservation_requests", "processors"))
            block("4. POSTGRES: seat already committed", state(5))
        workers(1, **arm); end = time.time() + 30       # restart processor; docker's restart policy does the same
        while time.time() < end and not rcli("XPENDING", "reservation_requests", "processors").startswith("0"): time.sleep(0.5)
        if i == 0: block("5. Request timeline (one request_id across API, Redis, PostgreSQL, worker)", timeline(rq, rid))
    ok(f"[{label}] no seat counted twice: confirmed_count == confirmed rows == {cycles}", val("SELECT confirmed_count FROM events WHERE id=5") == str(cycles) and val("SELECT count(*) FROM reservations WHERE event_id=5 AND status='CONFIRMED'") == str(cycles))
    ok(f"[{label}] pending entries list empty", rcli("XPENDING", "reservation_requests", "processors").startswith("0"))
    time.sleep(14 if prune_ms else 1)                  # let a sweep (every 10 s) run
    n = int(rcli("XINFO", "GROUPS", "reservation_requests").replace("\n", " ").split("consumers")[1].split()[0])
    L(f"[{label}] registered consumers after {cycles} crash/restart cycles: {n}")
    return n
def incident():
    E.start("p3_incident")
    hdr("P3. Incident: Ric Flair processing interruption (processor stops after PostgreSQL commit, before the Redis acknowledgment)", state(5),
        "No seat is double-counted and the client can read the result (the commit is the boundary). Investigation target: what the interruption leaves behind in Redis after repeated crashes/restarts. Expect one dead consumer record per crash when pruning is off (original behavior), and none when pruning is on (corrected).",
        "arm a one-shot crash between COMMIT and XACK; submit a request; capture evidence from every component; repeat the client request; restart the processor; build a timeline; repeat 3 crash cycles with PRUNE_IDLE_MS=0 (original) and PRUNE_IDLE_MS=5000 (corrected).")
    before = incident_run("ORIGINAL behavior", 0)
    after = incident_run("CORRECTED behavior", 5000)
    block("worker log: pruning in action", grep(E.worker_log(), "pruned dead consumer")[:500])
    ok(f"original leaves dead consumer records (3 crashes -> {before} registered)", before >= 4)
    ok(f"corrected leaves only the live worker ({after} registered)", after == 1)
    workers(1)

# ---------------- client screenshots ----------------
def shots():
    from playwright.sync_api import sync_playwright
    out = ROOT / "docs" / "screenshots"; out.mkdir(parents=True, exist_ok=True)
    if MODE == "native": ctl("restart", "api")
    t.wait_health(30); workers(1)
    if not t.snapshot(): t.demo()
    rej = val("SELECT a.student_code FROM reservations r JOIN attendees a ON a.id=r.attendee_id WHERE r.status='REJECTED' AND r.reason='EVENT_FULL' LIMIT 1")
    psql("DELETE FROM reservations WHERE attendee_id IN (SELECT id FROM attendees WHERE student_code IN ('S10020','S10021','S10022','S10023')) AND event_id=2; UPDATE events SET confirmed_count=(SELECT count(*) FROM reservations WHERE event_id=2 AND status='CONFIRMED') WHERE id=2;")
    with sync_playwright() as p:
        b = p.chromium.launch()
        for name, (w, h, mobile) in {"desktop": (1280, 1000, False), "mobile": (390, 844, True)}.items():
            c1, c2 = ("S10020", "S10021") if name == "desktop" else ("S10022", "S10023")   # separate attendees per screen size
            ctx = b.new_context(viewport={"width": w, "height": h}, device_scale_factor=2 if mobile else 1, is_mobile=mobile, has_touch=mobile)
            pg = ctx.new_page(); pg.goto(BASE_URL); pg.wait_for_selector(".ev"); time.sleep(1)
            shot = lambda tag: pg.screenshot(path=str(out / f"{name}-{tag}.png"), full_page=True)
            shot("1-availability")
            pg.fill("#lookup", "S10001"); pg.click("#find"); time.sleep(1); shot("2-confirmed")
            pg.fill("#lookup", rej); pg.click("#find"); time.sleep(1); shot("3-rejected-event-full")
            workers(0); psql(f"DELETE FROM reservations WHERE attendee_id IN (SELECT id FROM attendees WHERE student_code='{c1}') AND event_id=2")
            pg.fill("#code", c1); pg.locator(".ev", has_text="Miami").locator("button").click(); time.sleep(1.5); shot("4-pending")
            ctl("stop", "redis"); time.sleep(4.5); pg.fill("#code", c2)
            pg.locator(".ev", has_text="Miami").locator("button").click(); time.sleep(1.5); shot("5-unavailable-queue-down")
            ctl("start", "redis"); t.wait_health(30); ctl("stop", "api"); time.sleep(4.5); shot("6-unavailable-server-down")
            ctl("start", "api"); t.wait_health(30); workers(1); t.wait_settled(60)
            pg.fill("#lookup", c1); pg.click("#find"); time.sleep(1.5); shot("7-pending-became-confirmed")
            ctx.close()
        b.close()
    print(sorted(f.name for f in out.glob("*.png")))

if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    for k in ({"persistence": persistence, "replication": replication, "incident": incident, "shots": shots} if which == "all" else {which: globals()[which]}).values(): k()
    print("\nFAILED CHECKS:", E.FAILS or "none"); sys.exit(1 if E.FAILS else 0)
