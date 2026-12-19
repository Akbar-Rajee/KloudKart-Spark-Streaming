# Memo: live shopper numbers, where the trial stands

**To:** Nana Adjei, Head of Operations  **From:** Data Engineering  **Date:** 19 December 2026

**In short:** the live scoreboard works and a re-upload cannot double-count, but the system on trial is bigger than you need.

*Timings were measured on one ordinary laptop (4-core processor, 31 GB memory), with the system limited to 2 cores and 4 GB.*

## What you asked for
| You wanted | Where it stands |
|---|---|
| Activity queryable within 30 seconds | **Yes in testing**: a slowdown as files piled up was fixed on 18 December; in a 1½-hour test at today's traffic every file was in within 24 seconds |
| A per-category scoreboard, minute by minute | **Yes**: views, carts, purchases, sales value, shoppers and buyers |
| Copes with a messy feed, no phone calls | **Yes**: bad rows are set aside with a reason, never silently dropped |
| To hear when numbers go stale | **Yes**: a warning at ~45 seconds behind, then reminders and an all-clear |
| Proof, not promises | Two rehearsed failures; each time every count matched the original files |

The feed's hidden faults were real: prices sent in pesewas would have overstated a day's sales by 122%.

## Re-upload risk: **no, it cannot double-count**
Every event carries its own ID; later copies are refused and never counted. A re-uploaded afternoon (3,843 events) changed nothing, in the raw records or on the per-category scoreboard; unprotected, it would have added 50% to the day's purchases.

## Right size? **No: it is oversized**
Today's feed is about 27 events a second. A small, simple program with the same safeguards handled 80 times that, on an eighth of one processor core, and fell behind only at 160 times; the system on trial missed the target at tripled flash-sale traffic, expected within a year. **Recommendation:** switch to the small design, already built and giving identical numbers. Revisit at about 2,000 events a second.

## Added: a checkout-drop warning
For your phone-accessories problem: if shoppers keep adding to cart but stop paying, the promotion owner is told within about 13 minutes, with the first three things to check. On a recreated sale it warned, then cleared; on the real feed it raised no false alarm.

## What I could not verify
- **Finance's books:** purchases match the incoming files; Finance's totals were not compared.
- **A full day:** tested on the web team's simulator, at most 1½ hours of activity at a time.
- **Real phones and real shoppers:** warnings went to a test mailbox; the checkout warning fired only on a recreated sale.

**Before the fashion sale:** switch to the small design, send warnings to on-duty phones, and run one full trading day against Finance's totals.
