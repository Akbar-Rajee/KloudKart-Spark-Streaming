# ADR-004: Freshness alert — what it measures, when it fires, who it reaches

| | |
|---|---|
| **Status** | Accepted, 2026-12-17 |
| **Decision** | A monitor in **its own container** emails **data on-call** when data is **more than 30 s behind**: fire after 2 checks over, remind every 15 min, clear after 3 good checks. |
| **Evidence** | `evidence/stage5/` (inbox screenshot, the 7 emails, monitor log, timelines, reconcile); Drill 1 in `docs/operations/postmortem.md` |
| **Measured on** | Spark container 2 CPU / 4 GiB; PostgreSQL 16.16; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2); monitor 0.25 CPU / 256 MiB |

Built: `jobs/freshness_monitor.py`, service `freshness-monitor` in `docker-compose.yml` (profile `alerts`).

## Context
Nana's promise is "numbers in the database within 30 seconds of the file landing" (see docs/reports/latency_report.md: p95 7.5 s when healthy). Stage 4 showed what breaks it: **the job not running**. A crash costs 40–70 s of freshness even with an immediate restart (49.8 s after a 27 s outage on 19 December, with archiving on), and with nobody watching it costs everything until someone notices the scoreboard has stopped moving. Today, the person who notices is Nana's analyst, the customer of the data. The alert exists so that the data team finds out first.

## Decision

### 1. What is measured: lag = the worse of two signals
| Signal | How | Why it is needed |
|---|---|---|
| **Oldest waiting file** | Files in `landing/` (last 24 h) with no row in `file_manifest`; age = now − mtime | A dead or hung job commits nothing, so any metric computed from commits goes silent at exactly the wrong moment. This one keeps growing. |
| **Worst recent batch** | `max(worst_file_latency_s)` of batches committed in the last 20 s | Catches a job that is alive but slow (e.g. above tested volume, slow database). |

Both are the **same quantity the promise is written in**: seconds from landing to queryable. Not CPU, not "is the process up". A process can be up and stuck, and a busy CPU is not a problem by itself.

### 2. Where it runs: its own container
The monitor runs **next to** the streaming job, not inside it. A check that lives in the job dies with the job and stays silent. It reads the landing folder **read-only**, uses its own database connection, is pinned to 0.25 CPU / 256 MiB (measured: ~22 MiB, ~0% CPU), and Docker restarts it if it crashes (`restart: unless-stopped`). If the **database** is unreachable the lag counts as infinite, so the alert fires: numbers you cannot query are not fresh.

### 3. Threshold, interval and repeat behaviour
| Setting | Value | Reason |
|---|---|---|
| Threshold | **30 s** | It is the promise. Healthy p95 is 7.5 s and the worst measured healthy value is 21 s (re-upload burst); the flash-sale pace peaked at 19.8 s. So 30 s is never crossed by normal running, only by real problems. A lower threshold (e.g. 15 s) would fire during every re-upload burst; a higher one would let the promise be broken silently. |
| Check every | **10 s** | One third of the threshold, so a breach is seen quickly. Each check is one folder listing + 2 indexed queries (~22 MiB container, no measurable load). |
| Fire after | **2 consecutive checks over** | Debounce: one slow check (e.g. a single compile pause) does not page anyone. Worst-case time from breach to email = 2 × 10 s = **20 s**; worst case from the file landing to the email ≈ **50 s**. |
| Remind | **every 15 min while still firing** | One email per incident, not one per check (that would be ~90 emails in 15 min). A reminder confirms the problem is still real and nobody has fixed it. 15 min means a reminder arrives about the time a first responder should have acted. |
| Resolve after | **3 consecutive checks under** | Hysteresis: a backlog draining around 30 s does not flap FIRING/RESOLVED/FIRING. |
| State | Persisted in `logs/alert_state.json` | A restarted monitor does **not** re-send FIRING for an incident already announced (proven, below). |

### 4. Where it is delivered, and to whom
- **Email** to `data-oncall@` (the data team rota), seen in Mailpit in this lab. In production the same SMTP settings point at the company mail relay; the receiver is a group address so it survives holidays and people leaving.
- **Not to Nana's analyst.** They are told by the on-call person, in plain words ("the live board is about X minutes behind; we are fixing it"). The analyst's job is to use the board, not to restart Spark.
- **Fallback channel:** every check and every send (including a **failed** send) is a JSON line in `logs/freshness_monitor.log`. If mail is down the monitor keeps running and logs `alert_send_failed`.

### 5. What the email says (the first response)
Every FIRING/REMINDER email contains the current lag, the oldest waiting file, the time of the last successful commit, the **streaming job's own status** (running/stopped + heartbeat), and the first steps:
1. `ops.sh status`: is the job running?
2. Not running → `ops.sh start`. This is **always safe**: writes are duplicate-proof and the job resumes from its checkpoint (proven by the kill tests, ADR-002).
3. Running but not committing → `ops.sh logs 20`, check the database container.
4. Running and committing but slow → a backlog is draining or volume is above tested capacity; watch it fall, then escalate.
5. Tell the analyst the board is behind until RESOLVED arrives.

The full procedure is in `docs/operations/runbook.md` ("Freshness alert").

## Evidence (real runs, 2026-12-17)
| Test | What happened | Result |
|---|---|---|
| **Fire and clear** | Feed at normal pace; job stopped 12:02:08 | **FIRING 12:02:55** (lag 46 s, 16 files waiting, "job stopped"); job restarted 12:04:06; **RESOLVED 12:05:39** ("was down 2m43s, worst 162s") |
| **No false alarm under load** | Flash-sale files every 1.5 s, job healthy, 20 checks | Lag p50 16.3 s, max 19.8 s, **0 alerts** |
| **Reminder** (interval set to 1 min for the test only) | Job stopped 12:10:14 | FIRING 12:10:51, then STILL FIRING at 12:11:51, 12:12:53, 12:13:55. **One per interval, not one per check** |
| **Monitor restarted while firing** | Container restarted 12:11:36 | **No second FIRING**; the reminder cadence carried on from saved state |
| **Recovery** | Job restarted 12:12:55 | RESOLVED 12:14:37 ("was down 3m46s, worst 224s") |
| **Data after both outages** | `reconcile.py --all` | **7/7 PASS** over 505 files, 52,182 events |

Inbox: 7 emails in total for 2 incidents (`evidence/stage5/mailpit_inbox.jpg`, `alert_emails.txt`).

## Alternatives considered
| Option | Why not (here) |
|---|---|
| Check inside the Spark job (e.g. a `StreamingQueryListener`) | Dies with the job. Silent during the most common failure. |
| Alert on "process not running" | Misses a hung job, a slow job, and a dead database. Tests a cause, not the promise. |
| Alert on Spark's `processedRowsPerSecond` | Measures throughput, not freshness; a quiet night looks like an outage. |
| One email per check while firing | ~6 per minute; people learn to filter it, and then miss the next real one. |
| Prometheus + Alertmanager / Grafana | The right tool at company scale (routing, silences, escalation), and our rules map 1:1 (`for: 20s`, `repeat_interval: 15m`). For one pipeline on one machine it is three more services to run. Revisit when a second pipeline needs alerting. |
| Slack/Teams webhook | Faster to see than email, but needs a secret webhook URL (handled like a password) and an account the lab does not have. A second `send()` target; no other change. |

## Consequences
- The data team learns about a stall in **≤ ~50 s** from the first late file, instead of when the analyst complains.
- One more small container to run; its config is environment variables only, no secrets in code (the DB password comes from `.env` like everything else).
- **Limits (stated, not hidden):**
  - The monitor cannot tell "no files are arriving" (the shop is quiet, or the **upstream** export stopped) from "all is well", because both mean nothing is waiting. Detecting a silent upstream needs an expected-rate rule (e.g. "no new file for 5 minutes between 08:00 and 22:00"). Proposed, not built.
  - If the monitor itself and the mail relay both fail, nothing alerts. Docker's restart policy covers the monitor crashing; in production, a dead-man's-switch (an external service expecting a heartbeat) would cover the rest.
  - The monitor runs on the same laptop as the job, so it cannot report the laptop or Docker Desktop being off. Seen on 2026-12-17 at 16:55 UTC: every container stopped at once and stayed down for about 21 hours with no alert. The restart policy did not bring the monitor back when Docker started again, because Docker counts a stop of the whole engine as a deliberate stop. The dead-man's-switch above is the fix in production; on the laptop, the runbook's start-up step is run by hand.
  - Files older than 24 h that were never loaded are ignored by the check (so a stray old file cannot page forever). The reconciler's C6 check catches them instead.
