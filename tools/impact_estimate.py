"""
impact_estimate.py - what each defect would do to Nana's numbers if uncaught.

Independent of Spark on purpose: plain Python csv over the landed files. For
each defect it computes the error a NAIVE pipeline would put into the
purchases count and purchase value (GHS), so docs/reports/data_findings.md can rank defects
by danger to revenue with real numbers rather than adjectives.

Usage: python tools/impact_estimate.py <landing folder> [catalogue profile.json]
"""
import csv
import json
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

folder = Path(sys.argv[1])
cat = {}
if sys.argv[2:]:                      # optional second argument: the catalogue JSON
    for r in json.loads(Path(sys.argv[2]).read_text())["catalogue_for_seed"]:
        cat[int(r["product_id"])] = (r["catalogue_category"], float(r["list_price_ghs"]))

BUY = {"purchase", "checkout"}
FMT = ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"]


def ts(s):
    s = (s or "").strip()
    if re.fullmatch(r"\d{12,14}", s):
        return datetime.fromtimestamp(int(s) / 1000, tz=timezone.utc)
    for f in FMT:
        try:
            d = datetime.strptime(s, f)
            return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return None


def num(s):
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


files = sorted(folder.glob("events_*.csv"))
all_rows, first_lines_of_headerless = [], []
for f in files:
    landed = datetime.fromtimestamp(f.stat().st_mtime, tz=timezone.utc)
    with f.open(newline="") as fh:
        rows = list(csv.reader(fh))
    if rows and rows[0][:1] == ["event_id"]:
        expected, rows = len(rows[0]), rows[1:]
    else:
        expected = max(len(r) for r in rows)
        first_lines_of_headerless.append(rows[0])
    for r in rows:
        all_rows.append((f.name, landed, expected, r))


EVENT_TYPE_COL = 6   # event_type is the 7th column of the feed's CSV header

def is_purchase(r):
    return len(r) > EVENT_TYPE_COL and r[EVENT_TYPE_COL].strip().lower() in BUY


def good(r, expected):
    """Our pipeline's validity rules (mirrors jobs/common/parsing.py)."""
    if len(r) < expected:
        return False
    q = num(r[7])
    return ts(r[1]) is not None and q is not None and q >= 1 and q == int(q)


def value(r, convert_pesewas=True, salvage_text=False):
    p, c = r[8].strip(), r[9].strip().upper()
    if salvage_text:
        p = re.sub(r"(?i)^GHS\s*", "", p).replace(",", "")
    v = num(p) if re.fullmatch(r"\d+(\.\d{1,2})?", p) else None
    if v is None:
        return None
    if c == "GHP" and convert_pesewas:
        v /= 100
    return v * int(num(r[7]))


# ------------------------------------------------ the correct answer (ours)
seen, ours = set(), []
for name, landed, exp, r in all_rows:
    if good(r, exp) and r[0] not in seen:
        seen.add(r[0])
        ours.append((name, landed, r))
our_p = [r for _, _, r in ours if is_purchase(r)]
our_val = sum(v for v in (value(r) for r in our_p) if v is not None)

out = {"correct": {"purchases": len(our_p), "purchase_value_ghs": round(our_val, 2),
                   "purchases_price_unknown": sum(1 for r in our_p if value(r) is None)}}

# 1. no de-duplication (plain append of every valid row)
valid_p = [r for _, _, e, r in all_rows if good(r, e) and is_purchase(r)]
out["no_dedup"] = {"extra_purchases": len(valid_p) - len(our_p),
                   "extra_value_ghs": round(sum(v for v in (value(r) for r in valid_p) if v) - our_val, 2)}

# 2. the re-upload incident: replay re-copies the later half of the files
window = {f.name for f in files[-max(4, len(files) // 2):]}
re_p = [r for n, _, r in ours if n in window and is_purchase(r)]
out["reupload_without_dedup"] = {"files_reuploaded": len(window), "extra_purchases": len(re_p),
                                 "extra_value_ghs": round(sum(v for v in (value(r) for r in re_p) if v), 2),
                                 "pct_of_true_purchases": round(100 * len(re_p) / len(our_p), 1)}

# 3. pesewas read as cedis
gh = [r for r in our_p if r[9].strip().upper() == "GHP" and value(r) is not None]
out["pesewas_not_converted"] = {"purchases_affected": len(gh),
                                "overstatement_ghs": round(sum(value(r, False) - value(r) for r in gh), 2)}

# 4. text prices "salvaged" instead of marked unknown
tx = [r for r in our_p if value(r) is None and value(r, salvage_text=True) is not None]
true_tx = sum(cat[int(r[4])][1] * int(num(r[7])) for r in tx if r[4].strip().isdigit() and int(r[4]) in cat)
out["text_price_salvaged"] = {"purchases_affected": len(tx),
                              "salvaged_value_ghs": round(sum(value(r, salvage_text=True) for r in tx), 2),
                              "catalogue_value_ghs": round(true_tx, 2)}

# 5. header=true on headerless files: first event silently becomes the header
lost = first_lines_of_headerless
out["header_true_on_headerless_files"] = {"files": len(lost), "events_lost": len(lost),
                                          "purchases_lost": sum(1 for r in lost if is_purchase(r))}

# 6. purchases we quarantine (cannot be trusted): Finance will have these
q_p = [r for _, _, e, r in all_rows if not good(r, e) and is_purchase(r)]
out["quarantined_purchase_rows"] = {"rows": len(q_p),
                                    "by_cause": dict(Counter(
                                        "truncated" if len(r) < e else "bad_time" if ts(r[1]) is None else "bad_quantity"
                                        for _, _, e, r in all_rows if not good(r, e) and is_purchase(r)))}

# 7. category taken from the event label instead of the catalogue
mis = [r for r in our_p if r[4].strip().isdigit() and int(r[4]) in cat
       and r[5].strip().lower().replace("&", "and") != cat[int(r[4])][0].lower()]
out["category_from_label"] = {"purchases_in_wrong_category": len(mis),
                              "value_ghs": round(sum(value(r) or 0 for r in mis), 2)}

# 8. lateness: a scoreboard that drops events later than a watermark
late = defaultdict(int)
for _, landed, r in ours:
    if is_purchase(r):
        lag = (landed - ts(r[1])).total_seconds()
        for thr, lab in ((120, ">2min"), (600, ">10min"), (1800, ">30min"), (7200, ">2h")):
            if lag > thr:
                late[lab] += 1
out["purchases_dropped_by_watermark"] = dict(late)
out["purchases_dated_previous_utc_day"] = sum(1 for _, landed, r in ours
                                              if is_purchase(r) and ts(r[1]).date() < landed.date())

# 9. naive string match on event_type ('purchase' only)
out["exact_match_purchase_only"] = {"purchases_missed": sum(1 for r in our_p if r[6] != "purchase")}

print(json.dumps(out, indent=2))
