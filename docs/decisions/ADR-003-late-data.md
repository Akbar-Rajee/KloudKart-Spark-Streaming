# ADR-003: Late data — never dropped, settled after 30 minutes

| | |
|---|---|
| **Status** | Accepted, 2026-12-17 |
| **Decision** | Late events are **always counted in their own minute**; a minute is **settled 30 minutes after it ends**, and any later change to it is **logged** in `scoreboard_late_arrivals`. |
| **Evidence** | `docs/reports/data_findings.md` F7 (lateness measured); `evidence/stage4/` (out-of-order and very late delivery: `ooo_*`) |
| **Measured on** | Spark container 2 CPU / 4 GiB; PostgreSQL 16.16; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |

## Context
Measured lateness (`landed_at − event_time`, distinct events, Cohort_1, normal run; flash run in brackets):

| Arrives | Events | Share | Purchases |
|---|---:|---:|---:|
| ≤ 30 s | 29,954 | 95.6% | |
| 30 s – 2 min | 316 | 1.0% | (dd/MM rows: format drops seconds) |
| 2 – 30 min | 939 | 3.0% | |
| **30 min – 2 h** | **0** | **0%** [0] | |
| 2 h – 30 h | 121 | 0.39% | 2 [10] |

p95 26 s, p99 20 min, p99.5 24 min, max 30 h. There is a **natural gap**: nothing arrives between 30 minutes and 2 hours late. The very-late events are a separate population (devices or stores flushing a backlog), not the tail of normal delay.

Two needs pull in opposite directions:
- **Finance:** every purchase must count, whenever it arrives (2 purchases per 20 minutes would be lost by a 30-minute cut-off; 23 by a 2-minute one).
- **The live scoreboard:** Nana's analyst needs to know when a minute's figures are final, or they will compare a still-filling minute with a complete one.

## Decision
1. **The raw table never drops a late event.** Lateness only affects reporting.
2. The scoreboard counts every event **in the minute it happened** (event time, not arrival time), whenever it arrives. Because increments come from newly inserted rows (ADR-002), a late event is still counted once.
3. **Settlement threshold = 30 minutes after the minute ends.** `v_scoreboard_minute.is_settled` tells the analyst which minutes are final. This covers 99.6% of events and sits in the observed gap.
4. An event that arrives **after its minute settled** is still counted, and the change is logged in `scoreboard_late_arrivals` (which minute, which category, how many events or purchases, which batch, when). Each batch also records `late_beyond_threshold`.
5. A day is a **UTC day**. Ghana is UTC+0 with no daylight saving, so this is Kloud Kart's business day. A purchase from yesterday arriving today goes to yesterday's total, and the late-arrival log shows that yesterday changed (1 purchase in the 20-minute normal run).

The threshold is a configuration value (`SETTLE_MINUTES`), applied in SQL, not in Spark state, so changing it does not invalidate the checkpoint.

## Alternatives considered
| Option | Cost |
|---|---|
| Spark watermark of N minutes + windowed aggregation, dropping later events | Loses purchases Finance has: 2 per 20 min at 30 min [10 in a flash sale], 23 at 2 min. Directly breaks "matches Finance exactly". |
| Watermark of 30 hours, to keep everything | 30 hours of window state per category in the checkpoint; still drops anything later; state is lost on a query change. |
| Count late events in the minute they *arrived* | Scoreboard never matches the raw table by event time; Finance's day totals would differ from the scoreboard's. |
| 2-minute or 10-minute settlement | Inside the 2–30 min band: 3% of events would routinely "restate" settled minutes, which is noise for the analyst. |
| 2-hour settlement | Also in the gap, but the analyst waits 4× longer for final numbers with no gain (0 events between 30 min and 2 h). |

## Consequences
- Nothing Finance has is ever missing from the raw table; the scoreboard always equals the raw table (`v_scoreboard_mismatch` = 0 rows).
- **Cost:** a "settled" minute can still change, by 0.4% of events in this feed. It is never silent: every change is in `scoreboard_late_arrivals`.
- **If the threshold is wrong:** if real-world lateness grows into the 30 min – 2 h band, settled minutes restate more often. Monitoring: the restatement count per day; the fix is a configuration change.
- Yesterday's figures can change after midnight (very-late events). The rule for Finance: treat a day as closed only after 30 hours, or reconcile with the late-arrival log (`docs/reports/data_findings.md`, F7).
