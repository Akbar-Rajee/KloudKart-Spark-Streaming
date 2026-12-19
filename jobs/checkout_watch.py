"""
checkout_watch.py - tells the promotion owner, within minutes, when shoppers in a
category stop turning carts into purchases (Stage 9 improvement).

Why: Nana's flash-sale example. Shoppers added phone accessories to cart and did
not check out; it was seen the next morning, too late to change the offer.

Every CHECK_EVERY_S it asks the database (sql/006_checkout_watch.sql) for each
category's cart-to-purchase rate over the last 15 whole minutes against the same
category's rate over the two hours before. The SQL decides the verdict; this
script only adds the alert behaviour, the same as the freshness alert (ADR-004):
  FIRING    after BREACH_CHECKS consecutive "CHECKOUT DROP" checks
  REMINDER  every REMIND_MINUTES while it lasts
  RESOLVED  after CLEAR_CHECKS consecutive "normal" checks
  "too little traffic to judge" neither fires nor clears (it holds).
While the freshness alert is firing the numbers are incomplete, so it does not
judge at all (the data on-call is already being told).

State is per category and saved, so a restart does not re-send.
Runs in its own container (docker compose --profile alerts).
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

CHECK_EVERY_S = float(os.environ.get("CHECK_EVERY_S", "60"))
BREACH_CHECKS = int(os.environ.get("BREACH_CHECKS", "2"))
CLEAR_CHECKS = int(os.environ.get("CLEAR_CHECKS", "3"))
REMIND_MINUTES = float(os.environ.get("REMIND_MINUTES", "30"))
LOG_DIR = Path(os.environ.get("LOG_DIR", "/opt/kloudkart/logs"))
SMTP_HOST = os.environ.get("SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "1025"))
MAIL_FROM = os.environ.get("ALERT_FROM", "shopper-alerts@kloudkart.local")
MAIL_TO = os.environ.get("CHECKOUT_ALERT_TO", "promotions-desk@kloudkart.local")
STATE_FILE = LOG_DIR / "checkout_watch_state.json"
LOG_FILE = LOG_DIR / "checkout_watch.log"
FRESHNESS_STATE = LOG_DIR / "alert_state.json"     # written by freshness_monitor.py
DROP, NORMAL = "CHECKOUT DROP", "normal"

FIRST_STEPS = """What to do first (promotion owner on duty):
 1. Try to buy something in this category on the live site, on a phone, to the end
    of payment. A broken step (payment, delivery fee, stock, an error) is the most
    common cause and the quickest to fix.
 2. If checkout works: compare the offer with what shoppers see elsewhere (price
    after discount, delivery cost and time). Carts without purchases during a sale
    usually mean the deal is not good enough at the last step.
 3. Decide while the sale is still running: fix, extend or deepen the offer, or
    accept it, and note the decision for the sale review.
If the numbers themselves look wrong, forward this to the data on-call."""


def now():
    return datetime.now(timezone.utc)


def log(rec):
    rec = {"ts": now().isoformat(timespec="seconds"), **rec}
    line = json.dumps(rec, default=str)
    print(line, flush=True)                       # docker logs: works even when the disk is full
    try:
        with LOG_FILE.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except OSError as e:                          # disk full / read-only: keep watching
        print(json.dumps({"event": "log_write_failed", "error": str(e)}), file=sys.stderr, flush=True)


def load_state():
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def save_state(s):
    tmp = STATE_FILE.with_suffix(".tmp")          # temp file + rename: never half-written
    try:
        tmp.write_text(json.dumps(s, default=str), encoding="utf-8")
        tmp.replace(STATE_FILE)
    except OSError as e:          # state is also in memory; losing the file only matters on restart
        print(json.dumps({"event": "state_write_failed", "error": str(e)}), file=sys.stderr, flush=True)


def numbers_are_fresh():
    """False while the freshness alert is firing: then the recent window is incomplete."""
    try:
        return not json.loads(FRESHNESS_STATE.read_text(encoding="utf-8")).get("firing", False)
    except (OSError, ValueError):
        return True                                # no freshness monitor state: judge anyway


def connect():
    return psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"],
                           dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
                           password=os.environ["PGPASSWORD"], autocommit=True, connect_timeout=5,
                           # a paused or half-open database must not hang the watchdog: each
                           # query gives up after 5 s, a dead peer is noticed in ~25 s
                           options="-c statement_timeout=5000",
                           keepalives=1, keepalives_idle=10, keepalives_interval=5, keepalives_count=3)


def check(conn):
    cur = conn.execute("SELECT * FROM kloudkart.checkout_watch()")
    cols = [d.name for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def send(kind, row, cs):
    cat = row["category"]
    if kind == "RESOLVED":
        subj = (f"[RESOLVED] {cat}: checkouts back to normal "
                f"({row['recent_pct']}% of carts bought; drop lasted {cs['lasted']})")
        meaning = "Shoppers in this category are again buying at about their usual rate."
    else:
        tag = "[CHECKOUT DROP]" if kind == "FIRING" else f"[STILL DROPPED, {cs['lasted']}]"
        subj = (f"{tag} {cat}: only {row['recent_pct']}% of carts became purchases "
                f"in the last 15 min (normally {row['normal_pct']}%)")
        meaning = ("Shoppers in this category are adding to cart but far fewer than usual are "
                   "paying. The fall is too large to be chance at this much traffic.")
    body = f"""{subj}

What this means: {meaning}

Category:                         {cat}
Carts in the last 15 minutes:     {row['recent_carts']}
Purchases in the same minutes:    {row['recent_purchases']} (about {row['expected_purchases']} expected at the usual rate)
Carts bought, last 15 minutes:    {row['recent_pct']}%
Carts bought, the 2 hours before: {row['normal_pct']}%
Checked at (UTC):                 {now().isoformat(timespec='seconds')}
Drop first seen (UTC):            {cs.get('fired_at')}

{FIRST_STEPS if kind != 'RESOLVED' else 'No action needed. Note what was changed, if anything, for the sale review.'}

Live view for the analyst: kloudkart.v_checkout_watch
"""
    msg = EmailMessage()
    msg["Subject"], msg["From"], msg["To"] = subj, MAIL_FROM, MAIL_TO
    msg.set_content(body)
    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as s:
            s.send_message(msg)
        log({"event": "alert_sent", "kind": kind, "category": cat, "subject": subj})
    except OSError as e:                           # mail down must not stop the watch
        log({"event": "alert_send_failed", "kind": kind, "category": cat, "error": str(e)})


def fmt_dur(seconds):
    seconds = int(seconds)
    return f"{seconds // 60}m{seconds % 60:02d}s"


def step(st, rows):
    """Advance each category's alert state by one check; send what is due."""
    for row in rows:
        cs = st.setdefault(row["category"], {"firing": False, "drop": 0, "normal": 0,
                                             "fired_at": None, "last_sent": None})
        if row["verdict"] == DROP:
            cs["drop"], cs["normal"] = cs["drop"] + 1, 0
        elif row["verdict"] == NORMAL:
            cs["drop"], cs["normal"] = 0, cs["normal"] + 1
        # too little traffic: hold both counters
        if cs["firing"]:
            cs["lasted"] = fmt_dur((now() - datetime.fromisoformat(cs["fired_at"])).total_seconds())
        if not cs["firing"] and cs["drop"] >= BREACH_CHECKS:
            cs.update(firing=True, fired_at=now().isoformat(timespec="seconds"), lasted="0m00s")
            send("FIRING", row, cs)
            cs["last_sent"] = now().isoformat()
        elif cs["firing"] and cs["normal"] >= CLEAR_CHECKS:
            send("RESOLVED", row, cs)
            cs.update(firing=False, fired_at=None, last_sent=None)
        elif (cs["firing"] and
              (now() - datetime.fromisoformat(cs["last_sent"])).total_seconds() >= REMIND_MINUTES * 60):
            send("REMINDER", row, cs)
            cs["last_sent"] = now().isoformat()


def main():
    log({"event": "watch_start", "check_every_s": CHECK_EVERY_S, "breach_checks": BREACH_CHECKS,
         "clear_checks": CLEAR_CHECKS, "remind_minutes": REMIND_MINUTES, "to": MAIL_TO})
    st = load_state()
    conn = None
    while True:
        try:
            if not numbers_are_fresh():
                log({"event": "held", "reason": "freshness alert firing: recent numbers incomplete"})
            else:
                conn = conn if conn is not None and not conn.closed else connect()
                rows = check(conn)
                if not rows:
                    log({"event": "check", "note": "no carts in the last 2h15m: nothing to judge"})
                else:
                    summary = {r["category"]: [r["verdict"], r["recent_pct"], r["normal_pct"],
                                               float(r["z"]) if r["z"] is not None else None] for r in rows}
                    log({"event": "check", "categories": summary})
                step(st, rows)
                save_state(st)
        except psycopg.Error as e:                 # DB down: the freshness alert covers it
            conn = None
            log({"event": "check_failed", "error": type(e).__name__})
        time.sleep(CHECK_EVERY_S)


if __name__ == "__main__":
    sys.exit(main())
