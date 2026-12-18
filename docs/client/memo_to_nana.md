# Memo: live shopper numbers, where the trial stands

**To:** Nana Adjei, Head of Operations  **From:** Data Engineering  **Date:** 18 December 2026

**In short:** the live scoreboard works, and a re-upload cannot double-count. But the system on trial is bigger than you need: a smaller design does the job faster on less. Three things should be done before the fashion sale.

*Timings were measured on one ordinary laptop (4-core processor, 31 GB memory), with the system limited to 2 cores and 4 GB.*

## What you asked for
| You wanted | Where it stands |
|---|---|
| Activity queryable within 30 seconds | **Yes in testing, now that a slowdown is fixed.** Early on, 95 in 100 files within 8 seconds. Until 18 December it slowed as the day went on; it now moves each file aside once loaded, and in a 1½-hour test at today's traffic every file was within 24 seconds. A full day is not yet tested. During a restart: about half a minute |
| A per-category scoreboard, minute by minute | **Yes**: views, carts, purchases and sales value, refreshed every few seconds; now also distinct shoppers and buyers |
| Copes with a messy feed, no phone calls | **Yes**: late, out-of-order, re-sent and broken rows are handled; bad rows are set aside with a reason, never silently dropped |
| To hear from the system when numbers go stale | **Yes**: a warning once numbers are ~45 seconds behind, reminders every 15 minutes, an all-clear after. Quiet through a normal flash sale |
| Proof, not promises | Two rehearsed failures. The system was cut off mid-write, and a new measure was switched in mid-day. Each time, every count was checked against the original files: nothing double-counted, nothing missed |

The feed's hidden faults were real. Prices sent in pesewas would have overstated a day's sales value by 122%. Half of all purchases arrive spelled in ways a simple count misses.

## Re-upload risk: **no, it cannot double-count**
Every event carries its own ID. The first copy is kept, later copies are refused, and the scoreboard counts only kept events: raw events and scoreboard alike. A re-uploaded afternoon (3,843 events) left purchases, sales value and the scoreboard unchanged; unprotected, the same kind of re-upload would have added 50% to the day's purchases. Today a test run re-sent the feed by mistake: 3,008 copies were refused and none counted.

## Right size? **No: it is oversized**
Today's feed is about 27 events a second. That is not "big data". A small, simple program with the same rules and safeguards handled 40 times that, with 95 in 100 files within 11 seconds, on a tenth of one processor core. The system on trial used 1.4 GB of memory. It missed the target at the volume you expect within a year: tripled traffic during a flash sale. It also slowed as each day's files piled up (about 30 seconds after roughly 35 minutes of trading) until we changed one setting on 18 December. **Recommendation:** switch to the small design, which is already built and loaded identical numbers in testing. Revisit only if traffic reaches thousands of events a second. A later move from files to a message queue would reuse everything built: tested, it gave the same numbers and held 40 times today's traffic.

## Added: a checkout-drop warning
This is your phone-accessories sale problem. If shoppers in a category keep adding to cart but stop paying, the promotion owner is told 9 to 13 minutes after it starts (by calculation), with the first three things to check. It speaks only when the fall is both large (buying down by 40% or more) and too big to be chance; a milder fall is not flagged. On a recreated sale where buying fell from 23% of carts to 9%, it warned, then cleared. Run against every minute of the real feed, it raised no false alarms.

## What I could not verify
- **Finance's books.** Purchases match the incoming files exactly; one day's Finance totals would confirm the last step.
- **A full day of your real feed.** Tested on the web team's simulator: about an hour of activity, 700 files.
- **Real hardware and phones.** One laptop; warnings went to a test mailbox.
- **The checkout warning on real shoppers.** The simulator never changes buying habits, so it has fired only on a recreated sale.

**Before the fashion sale:** switch to the small design, send warnings to on-duty phones, and run one full trading day against Finance's totals.
