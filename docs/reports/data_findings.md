# Data findings: Kloud Kart shopper-event feed

**Feed:** `event_generator.py` run as shipped, cohort **`Cohort_1`**, 2026-12-17 11:02–11:22 UTC.
Two 20-minute runs: a **normal** day (`--minutes 20`) and a **flash sale** (`--flash-sale`).
**Machine:** see [evidence/environment.md](../../evidence/environment.md). Profiling ran in the Spark container (2 CPUs, 4 GiB).

## Summary
- **15 problems found** in the feed, each measured against the correct answer (929 purchases worth GHS 2,069,076 in a 20-minute normal run).
- **The three most dangerous** would each have made Nana's numbers badly wrong:
  - prices sent in pesewas: sales value **+122%** (F1);
  - purchases spelled four different ways (event types use 15 spellings in all): **half of all purchases missed** by an exact match (F2);
  - an afternoon re-uploaded: purchases **+50%** (F3).
- **Every line is accounted for:** header + quarantined + duplicate + loaded = lines in the files, with 0 files where three independent readers disagree (§4).
- **Rule of thumb for bad data:** quarantine an event that can't be trusted (1.0% of lines), keep and flag an event with a damaged side field (~2%). Nothing is silently dropped (§3).
- **10 things that look wrong but aren't** are listed so nobody "fixes" them (§2).

## Contents
1. [Findings ranked by danger to revenue](#1-findings-ranked-by-danger-to-revenue)
2. [Looks wrong, isn't (decoys)](#2-looks-wrong-isnt-decoys)
3. [How each defect is handled](#3-how-each-defect-is-handled)
4. [Every line accounted for](#4-every-line-accounted-for)
5. [Feed rate (input to the load test)](#5-feed-rate-input-to-the-load-test)
6. [What could not be verified](#6-what-could-not-be-verified)
7. [How the numbers were produced](#7-how-the-numbers-were-produced)

---

## 1. Findings ranked by danger to revenue

"Effect if uncaught" is measured: what a naive pipeline would have reported for the 20-minute normal run, against the correct answer (929 purchases, GHS 2,069,076). Flash-run figures in brackets.

| # | Finding | Category | How detected | Size (normal) | **Effect on Nana's numbers if uncaught** | Our handling |
|---|---|---|---|---|---|---|
| **F1** | **Prices in pesewas** (currency `GHp`, value ×100) | Unit error | `currency` values; per-product price consistency | 359 rows (1.1%), 11 purchases | **Purchase value overstated by GHS 2,529,119 — +122% of the true day** [GHS 4.49 M, +97%] | Convert ÷100; `price_status='pesewas_converted'` |
| **F2** | **15 spellings of 3 event types** (`PURCHASE`, `Purchase`, `checkout`, `AddToCart`, `PAGE_VIEW`…) | Inconsistent coding | Distinct raw values | 462 of 929 purchases (49.7%) are not spelled `purchase` | Exact match on `purchase` **misses 462 of 929 purchases (−50%)** [−1,026] | Case-insensitive mapping to `view` / `add_to_cart` / `purchase`; raw value kept |
| **F3** | **Re-upload of an afternoon** under new file names (last month's outage, `--replay`) | Duplicate delivery | Replay simulation: half the folder re-copied | 199 files | **+466 purchases (+50%), +GHS 1,050,515** [+1,017, +GHS 2.24 M] | `event_id` primary key + scoreboard updated only from newly inserted rows (proven in Stage 4) |
| **F4** | **Repeated `event_id` inside the feed**: identical copies (220 rows) and re-sent ids with *different* content (130 rows) | Duplicate / conflicting | Group by `event_id`, compare content hash | 350 rows (1.1%); re-sends arrive 0.1–16 min after the original | +14 purchases, **+GHS 44,865 (+2.2%)** | First-seen wins on `event_id`. All 130 conflicting re-sends are exact copies of *another* event in the same file, so dropping them loses nothing [101/102; the exception's twin was truncated and quarantined] |
| **F5** | **Wrong category label** on the event (`phones & accessories` on a Fashion item) | Wrong value | Per-product category among cleanly spelled rows | 175 rows with a variant spelling; **124 (71%) name the wrong category**; cleanly spelled labels are never wrong (0 / 31,505) | 6 purchases (GHS 23,622) on the wrong scoreboard line; Phones views +38, Appliances −39 | Category from the product catalogue (26 products, each with exactly one category and one price), label only as fallback |
| **F6** | **Files copied into place, not renamed** (~2% of files, per the generator source) | Non-atomic delivery | Generator code review; cannot be seen after the fact | 0 half-files seen in this batch diagnosis (all 399 files counted identically by three readers) | A streaming read during the copy would take a partial file and **never re-read it: silent loss** of that file's remaining rows | `file_manifest` stores the lines read per file; the reconciler compares with the file on disk |
| **F7** | **Late events**: 3% arrive 2–30 min late, 0.39% arrive **2–30 hours** late | Late arrival | `landed_at − event_time` | 939 rows 2–30 min; 121 rows > 2 h | A watermark that *drops* late rows loses 23 purchases at 2 min, **2 at 30 min** [82 / 10]. 79 events (1 purchase) belong to the **previous UTC day** → yesterday's Finance total changes after midnight | Raw table never drops late events. Scoreboard threshold defended in ADR-003 (data shows a natural gap: **nothing arrives between 30 min and 2 h late**) |
| **F8** | **Unparseable rows**: truncated lines, invalid `event_time` (`not_a_date`, `2026-13-45 99:99:99`, `0000-00-00…`, blank), quantity `0/−1/−2` | Malformed | Field count vs header, `try_` parsing | 319 rows (1.0%), **6 purchases** | Either a crash (strict parser) or 6 purchases silently missing vs Finance | Quarantined with the original line and reason; reported so Finance can explain the gap |
| **F9** | **Placeholder text prices** `GHS 240.00`, `1,240.00` | Wrong value | Same 240.00 / 1,240.00 across products whose true price is fixed | 72 rows, 2 purchases | "Salvaging" them books GHS 3,720 instead of the true GHS 1,923 [4,442 vs 8,905] | Price set to unknown (`corrupt_text`); event kept |
| **F10** | **Missing price** (`""`, `N/A`, `null`) | Missing value | Raw value scan | 128 rows, 5 purchases | 5 purchases with unknown value | Kept, `price_status='missing'`; scoreboard counts them in `purchases_price_unknown` |
| **F11** | **Files without a header row** | Structural | First line ≠ header | 11 files (2.8%) [7] | Reading with "first line = header" **silently drops 11 events** [7, incl. 1 purchase] | Files read as text; header lines removed by content |
| **F12** | **Extra column `ab_variant`** (values A / B / blank) | Schema drift | Field count 13 vs 12 | 2 files [6] | A strict 12-column reader crashes or mis-aligns the file | Spare column absorbed; truncation measured against the file's own header width |
| **F13** | **Corrupted / missing product id** | Missing value | Not in the 26-product catalogue; each bad id seen once | 146 missing, 91 out of catalogue | Product-level reports only; category falls back to the label | Kept, flagged (`category_source='label'`) |
| **F14** | **Missing session id** | Missing value | Blank field | 130 rows | Funnel-per-session analysis only; counts unaffected | Kept, NULL |
| **F15** | **`, Greater Accra` glued onto the city**, including `Lagos, Greater Accra` | Wrong value | Suffix scan | 72 rows | City breakdowns split one city into two | Suffix removed; original line kept in lineage |

**Revenue-risk order:** F1 (value ×2.2) > F2 (half the purchases missing) > F3 (+50% on an outage day) > F4 (+2%) > F5 / F6 / F7 / F8 (wrong line, silent loss or a Finance mismatch of a few purchases a day) > F9–F15 (value or attribute errors that leave counts intact).

---

## 2. Looks wrong, isn't (decoys)

| Observation | Why it is valid | Evidence |
|---|---|---|
| **~43% of rows have no `customer_id`** | Guest shoppers who haven't signed in; normal for e-commerce | Steady share in both runs: 13,591 / 31,680 (42.9%) and 29,200 / 69,441 (42.0%); every other field is valid |
| **Four timestamp formats** (`2026-12-17 11:02:30`, ISO `…T…+00:00`, epoch millis `1797…`, `17/12/2026 11:02`) | Different storefront components writing the same event | For every format the large majority of rows land within 30 s of the event; `dd/MM` rows land within 2 min only because that format drops the seconds (`lateness_by_format` in the profile) |
| **Timestamps without a time zone** | The feed is UTC, and Ghana is UTC+0 all year with no daylight saving, so there is no ambiguity | Naive and `+00:00` rows have identical lateness distributions; nothing lands "before it happened" (0 rows) |
| **`checkout` as an event type** | Another spelling of purchase, not a separate "checkout started" step | 149 sessions contain `checkout`: none also contain another purchase spelling, 145 contain a cart add |
| **`Lagos` (10.8% of rows)** | Plausibly cross-border shoppers in a neighbouring market. Not dropped: removing a whole city's shoppers would be a business decision, not a data fix | Steady share in both runs (10.8%, 10.1%); every other field valid. Listed under "could not verify" |
| **City with a comma, `"Kumasi, Greater Accra"`** | The CSV quotes it correctly; a proper CSV parser reads one field | Field counting ignores quoted commas; no mis-aligned rows |
| **Extra `ab_variant` column** | An A/B experiment tag, which is real data, not corruption | Values A / B / blank only |
| **Quantity always 1 for views** | That is what a view is | 0 valid views with quantity ≠ 1 |
| **File-name timestamp ≠ event time** | The name is the producer's wall-clock write time, not event time | We use the file's landing time and the event's own time; never the name |
| **`event_time` up to 30 h old** | Real events from a stalled device or store, not garbage | Plausible values; parsed correctly; the gap at 30 min–2 h shows a distinct "backfill" population |

---

## 3. How each defect is handled
A data rule rather than an architecture decision, so it lives here, beside the defects it handles (decided 2026-12-17).

**Why a rule is needed.** About 1.0% of data lines are damaged in ways that make the event untrustworthy (truncated, impossible timestamp, zero or negative quantity), and a further ~2% carry a damaged *side* field (price missing or placeholder, product id missing or corrupt, session missing, wrong category label). Files also vary in structure: about 2–3% have no header, some have an extra column (F8–F15 above). The job must neither crash on them nor silently drop them.

### 3.1 The rules, in short
1. **Read files as text, not as CSV with a header** → F11, F12, F8 handled without crashing.
2. **One shared parser** for diagnosis and pipeline (`jobs/common/parsing.py`), Spark built-ins only, `try_` functions so bad values cannot throw mid-batch.
3. **Quarantine only what cannot be trusted as an event** (time, quantity, truncation). Keep events with damaged side fields (price, product, session) and flag them, because dropping them would undercount purchases.
4. **`event_id` is the business key**, enforced by the database, not by Spark (F3, F4).
5. **Category from the catalogue** (F5). The derived catalogue is seeded into `ref_product`; in production it should come from the product master.
6. **Never drop late events from the raw table** (F7). Scoreboard policy: `docs/decisions/ADR-003-late-data.md`.
7. **Guard against half-read files** with a per-file line manifest and a reconciler (F6).
8. **Load tests cannot reuse the same cohort against a populated database**: a rerun of the generator re-emits every `event_id` (all 423 of 423 ids repeated in a test; a different cohort shared 0). Each load step uses a clean schema or its own cohort.

### 3.2 Quarantine or keep: the detail
**Read files as text** and parse with Spark built-ins (`from_csv`, `try_to_timestamp`, `try_cast`, regex guards), so no value can raise an error mid-batch, even with Spark 4's ANSI mode on. Header lines are removed by content; field count is checked against the file's own header width (or its widest row when there is no header).

**Quarantine** (`quarantine_events`, with the original line verbatim, the reason, source file, line number and batch) only when the *event itself* can't be trusted:

| Reason | Why the event can't be trusted |
|---|---|
| `truncated_row` | Fields are missing; we can't tell what the event was |
| `invalid_event_id` | No business key, so it can't be deduplicated |
| `invalid_event_time` / `implausible_event_time` | No minute and no day to count it in |
| `unknown_event_type` | Not a view, cart add or purchase |
| `invalid_quantity` (0, −1, −2) | Corruption, not refunds: it hits views (0.45%) as often as purchases (0.32%), and a view can't be refunded |
| `unknown_category` | Neither the catalogue nor the label gives a category |
| `contains_nul` (added 2026-12-18) | A NUL character: PostgreSQL text cannot store it, so the batch would fail on every restart. The stored copy has it replaced; the line hash is of the original. None in the feed so far |
| `implausible_quantity` (added 2026-12-18) | Quantity above 10,000 (the feed's maximum is 5). A data error, and it could overflow the scoreboard's purchase value. None in the feed so far |

The 2026-12-18 rules come from a robustness review: anything the database would refuse must be decided by the parser, or one line stops the pipeline. Limits in `jobs/common/rules.py`; tested in `tests/` (unit tests, a Spark-vs-Python parity check and a database integration test).

**Keep and flag** when the event is real but a side field is damaged, because dropping it would undercount purchases:

| Damage | Stored as |
|---|---|
| Price missing, or placeholder text (`GHS 240.00`, `1,240.00`) | `unit_price_ghs = NULL`, `price_status = missing / corrupt_text`; scoreboard `purchases_price_unknown` |
| Price in pesewas (`GHp`) | Converted ÷100, `price_status = pesewas_converted` |
| Price above GHS 1,000,000 after conversion (added 2026-12-18; the feed's maximum is 6,318.49) | `unit_price_ghs = NULL`, `price_status = implausible_price` |
| Wrong category label | Category from the catalogue; `category_label_mismatch = true` |
| Product id missing or not in the catalogue | Kept; `category_source = 'label'` |
| Session missing, city suffix | NULL / suffix removed; original in lineage |

### 3.3 Alternatives considered
| Option | Cost |
|---|---|
| `FAILFAST` CSV mode | One bad line stops the whole feed: Nana calls someone at 2 a.m. |
| `DROPMALFORMED` CSV mode | Silent loss; can't reconcile; Finance mismatch with no explanation. |
| Quarantine any row with any defect | Quarantines 5 + 2 purchases per 20 min for a missing price only: purchases undercount. |
| "Repair" placeholder prices from the catalogue | Invents a price that wasn't on the event; it may differ during a promotion discount. We store unknown and report it; the catalogue price is available for an *estimate* in reporting. |

### 3.4 Consequences
- Every line is accounted for: header + quarantined + valid = physical lines (reconciled, §4).
- Quarantine is reviewable and replayable: the raw line is kept, so a fixed rule can re-ingest it.
- **Cost:** 6 purchases per 20 minutes (normal) are in quarantine, not in the totals. Finance will have them. They are listed with reasons so the difference is explained, not mysterious.
- **If a rule is too strict** (for example, a new legitimate timestamp format appears), rows go to quarantine rather than being lost. Monitoring: quarantine rate per batch (`batch_log.quarantined`); a jump means the feed changed.

---

## 4. Every line accounted for

The generator's own log, Python's `csv` module and Spark all count the same rows in every file (0 files disagree).

| Bucket | Normal | Flash | How it is handled |
|---|---:|---:|---|
| **Physical lines in all files** | **32,387** | **70,583** | |
| − header lines | 388 | 392 | dropped by content (`event_id,…`), never by position |
| = **data lines** (= generator's reported rows) | **31,999** | **70,191** | |
| − quarantined: truncated row | 70 | 173 | kept verbatim in `quarantine_events` |
| − quarantined: invalid event_time | 103 | 210 | 〃 |
| − quarantined: invalid quantity (0, −1, −2) | 146 | 367 | 〃 |
| = **valid rows** | **31,680** | **69,441** | |
| − repeated event_id, identical content | 220 | 197 | dropped by business key (`event_id`) |
| − repeated event_id, different content | 130 | 102 | dropped by business key; proven to be copies (F4) |
| = **distinct events loaded** | **31,330** | **69,142** | `shopper_events` |

Files: 399 per run; 11 (normal) / 7 (flash) have no header; 388 + 11 = 392 + 7 = 399 ✓.
Distinct events by category and type (catalogue category) sum back to the total:

| Category | View | Add to cart | Purchase | Total (normal) | Total (flash) |
|---|---:|---:|---:|---:|---:|
| Phones and Accessories | 8,208 | 1,248 | 275 | 9,731 | 21,221 |
| Appliances | 6,005 | 946 | 220 | 7,171 | 16,066 |
| Fashion | 6,007 | 905 | 206 | 7,118 | 15,849 |
| Groceries | 6,115 | 967 | 228 | 7,310 | 16,006 |
| **Total** | 26,335 | 4,066 | **929** | **31,330** ✓ | **69,142** ✓ |

---

## 5. Feed rate (input to the load test)

| Run | Rows | Span | **Events / second** | Rows per file | File interval |
|---|---:|---:|---:|---:|---:|
| Normal | 31,999 | 1,200 s | **26.7** | 40–124 (mean 80) | 3.0 s |
| Flash sale | 70,191 | 1,202 s | **58.4** (2.19×) | 74–283 (mean 176) | 3.0 s |

Planning numbers for the load test: today **≈27 ev/s**, tripled **≈80 ev/s**, tripled + flash sale **≈175 ev/s**.

> **Cannot verify:** the simulator's normal day produces ~2.3 M events and ~67,000 purchases per 24 h, about 17× the 4,000 orders/day in the brief. We size against what the feed *delivers* (as the brief instructs), which makes every sizing conclusion conservative.

---

## 6. What could not be verified

- The mapping `checkout` → purchase is supported by session behaviour, but not confirmed by the web team.
- The product catalogue is **derived from the feed** (unambiguous: one category and one price per product), not from Kloud Kart's product master.
- Finance's own purchase totals were not available, so "matches Finance" is shown as two independent implementations agreeing, and the 6 quarantined purchase rows are the expected gap.
- Whether Kloud Kart serves shoppers in Lagos (10.8% of traffic) is assumed, not confirmed.
- The non-atomic copy (F6) was not caught in the act; the risk comes from the generator source and is guarded rather than observed.

---

## 7. How the numbers were produced
Reproducible, from the commands below.

| Step | Command | Output |
|---|---|---|
| Spark profile (same parser the pipeline uses) | `docker compose exec spark spark-submit /opt/kloudkart/jobs/profile_feed.py /opt/kloudkart/landing/_diag/normal normal` | [profile_normal.json](../../evidence/stage1/profile_normal.json), `profile_flash.json` |
| Independent row count (generator log vs Python `csv` vs Spark) | `python tools/check_generator_log.py evidence/stage1/generator_normal.log landing/_diag/normal evidence/stage1/profile_normal.json` | [crosscheck_normal.json](../../evidence/stage1/crosscheck_normal.json), `crosscheck_flash.json` |
| Independent revenue impact of each defect (plain Python, no Spark) | `python tools/impact_estimate.py landing/_diag/normal evidence/stage1/profile_normal.json` | [impact_normal.json](../../evidence/stage1/impact_normal.json), `impact_flash.json` |
| Supporting checks (quantity by type, city suffix, date ambiguity) | inline script, output kept | [extra_checks.txt](../../evidence/stage1/extra_checks.txt) |

The flash files are checked the same way with `flash` in place of `normal`. Machine: [evidence/environment.md](../../evidence/environment.md); profiling ran in the Spark container (2 CPUs, 4 GiB).
