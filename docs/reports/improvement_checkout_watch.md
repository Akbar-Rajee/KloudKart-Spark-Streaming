# Improvement beyond the brief: a checkout-drop warning

A feature rather than an architecture decision, so it is written up here, not as an ADR.

| | |
|---|---|
| **Built** | 2026-12-17: `sql/006_checkout_watch.sql` (function `checkout_watch()`, view `v_checkout_watch`), `jobs/checkout_watch.py`, service `checkout-watch` (profile `alerts`) |
| **In one line** | Emails the promotion owner when a category's carts stop turning into purchases: only when the fall is **large (≥ 40%)** and **not chance (z ≤ −3)** |
| **Proven** | 0 false alarms backtested at every minute of the real feed; fired and cleared on a recreated sale (23% → 9%); detection ~9–13 min by calculation |
| **Evidence** | `evidence/stage9/` (backtest, end-to-end alert test with both emails, detection-time calculation) |
| **Measured on** | Spark container 2 CPU / 4 GiB; PostgreSQL 16.16; watch container 0.1 CPU / 128 MiB; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |

## Context
The brief's problem statement is one incident: in last month's phone-accessories flash sale, shoppers added to cart and did not check out, "and nobody saw it in time to act". A live scoreboard makes that visible, but only if someone is staring at the right category at the right minute during a sale. The freshness alert (ADR-004) tells the data team that the numbers are late; nothing tells the business that the numbers are *bad*. Worth to Nana: the one failure she keeps citing gets caught during the sale, while the offer can still change. It also gets to the person who can act on it (the promotion owner), not to data engineering.

## Decision
Every minute, for each category, compare the cart-to-purchase rate over the last **15 whole minutes** with the same category's rate over the **2 hours before**. Say **CHECKOUT DROP** only when both hold:
- **large:** recent rate < 0.6 × normal (buying down by 40% or more);
- **not chance:** z ≤ −3, where z = (purchases − carts × normal rate) / √(carts × r × (1 − r)), the binomial standard score.

Too little traffic (< 30 recent carts, or < 100 baseline carts) says "too little traffic to judge", never an alert. Alert behaviour copies ADR-004, which the team already knows: fire after 2 consecutive DROP checks, remind every 30 min, clear after 3 normal checks, per category, with state saved across restarts. No judging while the freshness alert is firing, because the recent window is then incomplete. The email goes to the promotion desk in business language, with three first steps.

The rule lives in SQL, so the analyst can see what the alert sees (`SELECT * FROM kloudkart.v_checkout_watch`) and backtest it (`checkout_watch(as_of)`). It reads `v_scoreboard_minute`, so it follows the active scoreboard version.

## Why both tests (from the backtest)
At every minute of the real feed (63 checks × 4 categories, 99 of them with enough traffic to judge), the watch raised **0** alerts. Using **z alone would have fired 5 times**: at 2,155 carts in 15 minutes, a rate of 22.9% against 27.6% gives z = −4.86. At high volume a small, normal wobble is "statistically significant", so the size test is what keeps it quiet. The minimum-traffic rule mattered too. At 11:15 the "normal" came from a handful of late events and read 32% where the true rate is ~23%: z = −7.74, correctly not judged (`checkout_watch_backtest.txt`).

## What it can and cannot catch (by calculation, `checkout_watch_detection_time.txt`)
| Buying falls from 23% to | Alert after it starts | Volumes checked |
|---|---|---|
| 0% (checkout broken) | ~9 min | today, flash sale, tripled + flash |
| 10% | ~13 min | same |
| 15% | **not flagged** (under the 40% bar) | same |

At real volumes the size test, not the chance test, decides. So detection time is set by the 15-minute window and the 0.6 ratio, not by traffic. Tuning: a 10-minute window detects a broken checkout in ~7 min but is noisier; 0.7 catches a fall to 15% but makes false alarms more likely. Both are function parameters, to be set with the promotion desk from real sales.

## Alternatives considered
| Option | Why not |
|---|---|
| A dashboard tile with the rate per category | Needs someone watching at the right minute; the original failure was nobody looking |
| A fixed threshold ("alert below 15%") | Rates differ by category and by promotion; a category's own recent normal adapts |
| Session-level abandonment (carts with no purchase in the same session within N minutes) | More exact, but needs per-session state and a wait of N minutes before judging; the minute-level rate is already on the scoreboard and costs ~1 ms a minute |
| Put it inside the freshness monitor | Different audience (business, not data on-call) and different cadence; separate containers fail separately |

## Consequences
- Cost: one query a minute, ~1.1 ms on today's data; container at ~21 MiB, `cpus 0.1`, `mem_limit 128m`.
- **Not verified on real shoppers**: the simulator's buying rate never changes, so the true positive is a recreated sale in a scratch database: buying 23% → 9%, FIRING then RESOLVED, both emails in `checkout_watch_alert_test.txt`.
- It cannot tell *why* (price, payment fault, stock). The email lists checks in order of how quickly each is ruled out.
- A promotion that changes the mix of shoppers (many new visitors who browse) can lower the rate for honest reasons. The promotion owner judges, and the alert clears by itself once the 2-hour normal absorbs the new level.
