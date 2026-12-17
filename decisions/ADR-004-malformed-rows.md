# ADR-004: Malformed rows — quarantine what can't be trusted, flag what can

**Status:** Accepted, 2026-12-17

## Context
About 1.0% of data lines are damaged in ways that make the event untrustworthy (truncated, impossible timestamp, zero or negative quantity), and a further ~2% carry a damaged *side* field (price missing or placeholder, product id missing or corrupt, session missing, wrong category label). Files also vary in structure: 2–4% have no header, some have an extra column (data_findings.md F8–F15). The job must neither crash on them nor silently drop them.

## Decision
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

**Keep and flag** when the event is real but a side field is damaged, because dropping it would undercount purchases:

| Damage | Stored as |
|---|---|
| Price missing, or placeholder text (`GHS 240.00`, `1,240.00`) | `unit_price_ghs = NULL`, `price_status = missing / corrupt_text`; scoreboard `purchases_price_unknown` |
| Price in pesewas (`GHp`) | Converted ÷100, `price_status = pesewas_converted` |
| Wrong category label | Category from the catalogue; `category_label_mismatch = true` |
| Product id missing or not in the catalogue | Kept; `category_source = 'label'` |
| Session missing, city suffix | NULL / suffix removed; original in lineage |

## Alternatives considered
| Option | Cost |
|---|---|
| `FAILFAST` CSV mode | One bad line stops the whole feed: Nana calls someone at 2 a.m. |
| `DROPMALFORMED` CSV mode | Silent loss; can't reconcile; Finance mismatch with no explanation. |
| Quarantine any row with any defect | Quarantines 5 + 2 purchases per 20 min for a missing price only: purchases undercount. |
| "Repair" placeholder prices from the catalogue | Invents a price that wasn't on the event; it may differ during a promotion discount. We store unknown and report it; the catalogue price is available for an *estimate* in reporting. |

## Consequences
- Every line is accounted for: header + quarantined + valid = physical lines (reconciled, data_findings.md §1).
- Quarantine is reviewable and replayable: the raw line is kept, so a fixed rule can re-ingest it.
- **Cost:** 6 purchases per 20 minutes (normal) are in quarantine, not in the totals. Finance will have them. They are listed with reasons so the difference is explained, not mysterious.
- **If a rule is too strict** (for example, a new legitimate timestamp format appears), rows go to quarantine rather than being lost. Monitoring: quarantine rate per batch (`batch_log.quarantined`); a jump means the feed changed.
