"""
freshness_monitor.py - tells a person when Nana's numbers stop being fresh.

Runs in its OWN container (docker compose --profile alerts), so it keeps
watching when the streaming job dies; that is exactly when it matters.

Freshness = how long data has been waiting to become queryable. Two signals,
the worse of which is compared with the 30 s target:
  1. oldest WAITING file: in landing/ but not yet in file_manifest, age = now - mtime.
     Catches a dead or stuck job (a dead job commits nothing, so signal 2 goes blind).
  2. worst landed->queryable among batches committed in the last check window.
     Catches a job that is alive but slow.

Alert behaviour (ADR-005):
  FIRING    after BREACH_CHECKS consecutive checks over the threshold (debounce)
  REMINDER  every REMIND_MINUTES while still firing (not every check)
  RESOLVED  after CLEAR_CHECKS consecutive checks back under (hysteresis)
State is persisted, so a restarted monitor does not re-send.

Delivery: email over SMTP (Mailpit in this lab) + one JSON line per check in
logs/freshness_monitor.log (the log-based trail used in the post-mortem).
"""
import json
import os
import smtplib
import sys
import time
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

import psycopg

THRESHOLD_S = float(os.environ.get("FRESHNESS_THRESHOLD_S", "30"))
CHECK_EVERY_S = float(os.environ.get("CHECK_EVERY_S", "10"))
BREACH_CHECKS = int(os.environ.get("BREACH_CHECKS", "2"))
CLEAR_CHECKS = int(os.environ.get("CLEAR_CHECKS", "3"))
REMIND_MINUTES = float(os.environ.get("REMIND_MINUTES", "15"))
LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
LOG_DIR = Path(os.environ.get("LOG_DIR", "/opt/kloudkart/logs"))
SMTP_HOST = os.environ.get("SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "1025"))
MAIL_FROM = os.environ.get("ALERT_FROM", "pipeline-alerts@kloudkart.local")
MAIL_TO = os.environ.get("ALERT_TO", "data-oncall@kloudkart.local")
JOB_STATUS = LOG_DIR / "status_shopper_events_v1.json"
STATE_FILE = LOG_DIR / "alert_state.json"
LOG_FILE = LOG_DIR / "freshness_monitor.log"

FIRST_RESPONSE = """FIRST RESPONSE (runbook.md, "Freshness alert"):
 1. Is the job running?   docker compose exec spark bash /opt/kloudkart/jobs/ops.sh status
 2. NOT RUNNING -> start it: docker compose exec spark bash /opt/kloudkart/jobs/ops.sh start
    (safe at any time: every write is duplicate-proof; it resumes from its checkpoint)
 3. RUNNING but no recent batch -> ops.sh logs 20; look for query_failed / DB errors;
    check the database: docker compose ps db
 4. RUNNING and committing, but slow -> a backlog is draining (after an outage or a
    re-upload) or volume is above tested capacity; watch the lag fall, then escalate.
Tell the analyst the scoreboard is behind until RESOLVED arrives."""


def now():
    return datetime.now(timezone.utc)


def log(rec):
    rec = {"ts": now().isoformat(timespec="seconds"), **rec}
    with LOG_FILE.open("a") as fh:
        fh.write(json.dumps(rec, default=str) + "\n")
    print(json.dumps(rec, default=str), flush=True)


def load_state():
    try:
        return json.loads(STATE_FILE.read_text())
    except (OSError, ValueError):
        return {"firing": False, "over": 0, "under": 0, "fired_at": None,
                "last_sent": None, "max_lag_s": 0.0}


def save_state(s):
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(s, default=str))
    tmp.replace(STATE_FILE)


def connect():
    return psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"],
                           dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
                           password=os.environ["PGPASSWORD"], autocommit=True, connect_timeout=5)


def measure(conn):
    t = time.time()
    on_disk = {}
    for p in LANDING.glob("events_*.csv"):
        try:
            on_disk[p.name] = p.stat().st_mtime
        except FileNotFoundError:
            pass
    recent = {n: m for n, m in on_disk.items() if t - m < 86400}
    loaded = set()
    if recent:
        rows = conn.execute("SELECT source_file FROM kloudkart.file_manifest WHERE source_file = ANY(%s)",
                            (list(recent),)).fetchall()
        loaded = {r[0] for r in rows}
    waiting = {n: t - m for n, m in recent.items() if n not in loaded}
    oldest_waiting = max(waiting.values(), default=0.0)
    r = conn.execute(
        """SELECT max(worst_file_latency_s), max(committed_at),
                  extract(epoch FROM now() - max(committed_at))
           FROM kloudkart.v_batch_latency
           WHERE committed_at > now() - make_interval(secs => %s)""",
        (CHECK_EVERY_S * 2,)).fetchone()
    recent_worst = float(r[0]) if r[0] is not None else 0.0
    last = conn.execute("SELECT max(committed_at) FROM kloudkart.batch_log").fetchone()[0]
    return {"lag_s": round(max(oldest_waiting, recent_worst), 1),
            "oldest_waiting_s": round(oldest_waiting, 1), "files_waiting": len(waiting),
            "oldest_waiting_file": max(waiting, key=waiting.get) if waiting else None,
            "recent_batch_worst_s": round(recent_worst, 1),
            "last_commit_utc": last.isoformat() if last else None}


def job_state():
    try:
        s = json.loads(JOB_STATUS.read_text())
        return f"{s.get('state')} (heartbeat {s.get('heartbeat_utc')}, restarts {s.get('restarts')})"
    except (OSError, ValueError):
        return "unknown (no status file)"


def send(kind, m, st):
    subj = {"FIRING": f"[FIRING] Kloud Kart live numbers are {m['lag_s']:.0f}s behind (target {THRESHOLD_S:.0f}s)",
            "REMINDER": f"[STILL FIRING] Kloud Kart live numbers {m['lag_s']:.0f}s behind, for {st['firing_for']}",
            "RESOLVED": f"[RESOLVED] Kloud Kart live numbers fresh again (was down {st['firing_for']}, worst {st['max_lag_s']:.0f}s)"}[kind]
    meaning = ("Shopper events are again visible in the analytics database within the "
               f"{THRESHOLD_S:.0f}-second target; the live scoreboard is current." if kind == "RESOLVED" else
               "Shopper events that landed are not yet visible in the analytics database within "
               f"the {THRESHOLD_S:.0f}-second target, so the live scoreboard is behind.")
    body = f"""{subj}

What this means: {meaning}

Checked at (UTC):          {now().isoformat(timespec='seconds')}
Current lag:               {m['lag_s']} s
Oldest file still waiting: {m['oldest_waiting_file']} ({m['oldest_waiting_s']} s, {m['files_waiting']} file(s) waiting)
Worst recent batch:        {m['recent_batch_worst_s']} s
Last successful commit:    {m['last_commit_utc']}
Streaming job status:      {job_state()}
Alert started (UTC):       {st.get('fired_at')}

{FIRST_RESPONSE if kind != 'RESOLVED' else 'No action needed. Check the post-incident numbers with: python3 /opt/kloudkart/jobs/reconcile.py'}
"""
    msg = EmailMessage()
    msg["Subject"], msg["From"], msg["To"] = subj, MAIL_FROM, MAIL_TO
    msg.set_content(body)
    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as s:
            s.send_message(msg)
        log({"event": "alert_sent", "kind": kind, "subject": subj})
        return True
    except OSError as e:
        # mail down must not kill the monitor; the log line is the fallback channel
        log({"event": "alert_send_failed", "kind": kind, "subject": subj, "error": str(e)})
        return False


def fmt_dur(seconds):
    seconds = int(seconds)
    return f"{seconds // 60}m{seconds % 60:02d}s"


def main():
    log({"event": "monitor_start", "threshold_s": THRESHOLD_S, "check_every_s": CHECK_EVERY_S,
         "breach_checks": BREACH_CHECKS, "clear_checks": CLEAR_CHECKS, "remind_minutes": REMIND_MINUTES,
         "to": MAIL_TO})
    st = load_state()
    conn = None
    while True:
        try:
            conn = conn if conn is not None and not conn.closed else connect()
            m = measure(conn)
        except Exception as e:                      # DB down = numbers not fresh either
            conn = None
            m = {"lag_s": float("inf"), "oldest_waiting_s": None, "files_waiting": None,
                 "oldest_waiting_file": None, "recent_batch_worst_s": None,
                 "last_commit_utc": f"database unreachable: {type(e).__name__}"}
        over = m["lag_s"] > THRESHOLD_S
        st["over"] = st["over"] + 1 if over else 0
        st["under"] = 0 if over else st["under"] + 1
        if st["firing"]:
            st["max_lag_s"] = max(st["max_lag_s"], m["lag_s"] if m["lag_s"] != float("inf") else 0)
            st["firing_for"] = fmt_dur((now() - datetime.fromisoformat(st["fired_at"])).total_seconds())
        log({"event": "check", "state": "FIRING" if st["firing"] else "OK", **m})

        if not st["firing"] and st["over"] >= BREACH_CHECKS:
            st.update(firing=True, fired_at=now().isoformat(), max_lag_s=m["lag_s"], firing_for="0m00s")
            send("FIRING", m, st)
            st["last_sent"] = now().isoformat()
        elif st["firing"] and st["under"] >= CLEAR_CHECKS:
            send("RESOLVED", m, st)
            st.update(firing=False, fired_at=None, last_sent=None, max_lag_s=0.0)
        elif st["firing"] and (now() - datetime.fromisoformat(st["last_sent"])).total_seconds() >= REMIND_MINUTES * 60:
            send("REMINDER", m, st)
            st["last_sent"] = now().isoformat()
        save_state(st)
        time.sleep(CHECK_EVERY_S)


if __name__ == "__main__":
    sys.exit(main())
