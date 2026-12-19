"""
pyparse.py - the feed-parsing rules of common/parsing.py, in plain Python.

Used by the plain-Python poller (jobs/poller.py), the "simpler design" given a
fair hearing in the load test (ADR-005). Rule for rule the same as the Spark
version, so both designs must load identical rows from identical files; the load
test checks that they do (jobs/compare_designs.py).

Not used by reconcile.py on purpose: the reconciler stays an independent re-implementation.
"""
import csv
import hashlib
import re
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal

from .rules import MAX_QUANTITY, MAX_UNIT_PRICE_GHS, NUL, sanitise_for_storage

EVENT_TYPES = {"view": "view", "page_view": "view", "product_view": "view",
               "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "addtocart": "add_to_cart",
               "purchase": "purchase", "checkout": "purchase"}
CATEGORIES = {"phones and accessories": "Phones and Accessories", "appliances": "Appliances",
              "fashion": "Fashion", "groceries": "Groceries"}
HEADER_PREFIX = "event_id,"
MIN_TS = datetime(2020, 1, 1, tzinfo=timezone.utc)
MAX_FUTURE = timedelta(hours=1)
N_FIELDS = 13                                   # 12 feed columns + optional ab_variant

_EVENT_ID = re.compile(r"e-[0-9a-f]{13}")
_EPOCH = re.compile(r"[0-9]{12,14}")
_ISO_SECONDS_LEN = len("YYYY-MM-DDTHH:MM:SS")   # 19: the offset (Z or +HH:MM) starts after this
_ISO_OFFSET = re.compile(r"(Z|[+-]\d\d:\d\d)")
_INT = re.compile(r"[+-]?[0-9]+")
_PRICE = re.compile(r"[0-9]+(\.[0-9]{1,2})?")
_PID = re.compile(r"[0-9]{1,9}")
_QUOTED = re.compile(r'"[^"]*"')
_CITY_SUFFIX = re.compile(r",\s*Greater Accra$")
_SPACES = re.compile(r"\s+")
INT_MIN, INT_MAX = -2 ** 31, 2 ** 31 - 1


def _blank(v):
    if v is None:
        return None
    v = v.strip()
    return v or None


def parse_time(raw):
    """Same four formats, same order, as parsing.parse_events. All UTC."""
    t = (raw or "").strip()
    try:
        return datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    if len(t) > _ISO_SECONDS_LEN and t[10] == "T" and _ISO_OFFSET.fullmatch(t[_ISO_SECONDS_LEN:]):
        try:
            return datetime.strptime(t.replace("Z", "+00:00"), "%Y-%m-%dT%H:%M:%S%z").astimezone(timezone.utc)
        except ValueError:
            pass
    if _EPOCH.fullmatch(t):
        return datetime.fromtimestamp(int(t) / 1000, tz=timezone.utc)
    try:
        return datetime.strptime(t, "%d/%m/%Y %H:%M").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _price(raw_price, raw_currency):
    p = raw_price.strip() if raw_price is not None else None
    if p is None or p.lower() in ("n/a", "null"):
        return None, "missing"
    # not a plain number, or too long for decimal(14,2) (Spark's try_cast gives NULL)
    if not _PRICE.fullmatch(p) or Decimal(p) >= 10 ** 12:
        return None, "corrupt_text"
    cur = raw_currency.strip().upper() if raw_currency is not None else None
    if cur not in ("GHS", "GHP"):
        return None, "unknown_currency"
    v = Decimal(p)
    if cur == "GHP":
        v = (v / 100).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if v > MAX_UNIT_PRICE_GHS:
        return None, "implausible_price"
    return v, "pesewas_converted" if cur == "GHP" else "ok"


def _line_reason(ln, truncated, eid, ts, landed_at, etype, qty):  # noqa: PLR0911, PLR0913 - one rule per return, in parsing.parse_events' order
    """The quarantine reason of one data line, or None. Same order as Spark's."""
    if NUL in ln:
        return "contains_nul"
    if truncated:
        return "truncated_row"
    if not (eid and _EVENT_ID.fullmatch(eid)):
        return "invalid_event_id"
    if ts is None:
        return "invalid_event_time"
    if not (MIN_TS <= ts <= landed_at + MAX_FUTURE):
        return "implausible_event_time"
    if etype is None:
        return "unknown_event_type"
    if qty is None or qty < 1:
        return "invalid_quantity"
    if qty > MAX_QUANTITY:
        return "implausible_quantity"
    return None


def parse_file(name, text, landed_at, catalogue):
    """One whole file -> (events, quarantine, file_row, header_lines), as tuples in
    pg_sink's EVENT_COLS / QUAR_COLS / FILE_COLS order.
    catalogue: {product_id: category}."""
    lines = [(i, ln) for i, ln in enumerate(re.split(r"\r?\n", text), 1) if ln != ""]
    tokens = {i: _QUOTED.sub('""', ln).count(",") + 1 for i, ln in lines}
    headers = [i for i, ln in lines if ln.startswith(HEADER_PREFIX)]
    expected = max(tokens[i] for i in headers) if headers else max(tokens.values(), default=0)

    events, quarantine = [], []
    data_lines = 0
    for line_no, ln in lines:
        if ln.startswith(HEADER_PREFIX):
            continue
        data_lines += 1
        if NUL in ln:              # first rule; and csv.reader refuses a line containing NUL
            quarantine.append((hashlib.sha256(ln.encode("utf-8")).hexdigest(), "contains_nul",
                               sanitise_for_storage(ln), name, line_no, landed_at))
            continue
        f = next(csv.reader([ln]))
        f = [v if v != "" else None for v in f[:N_FIELDS]] + [None] * (N_FIELDS - min(len(f), N_FIELDS))
        (eid, etime, session, customer, pid, cat, etype_raw, qty_raw,
         price_raw, cur_raw, device, city) = f[:12]

        ts = parse_time(etime)
        etype = EVENT_TYPES.get((etype_raw or "").strip().lower())
        q = (qty_raw or "").strip()
        qty = int(q) if _INT.fullmatch(q) and INT_MIN <= int(q) <= INT_MAX else None
        eid = eid.strip() if eid is not None else None

        reason = _line_reason(ln, tokens[line_no] < expected, eid, ts, landed_at, etype, qty)

        product_id = int(pid.strip()) if pid is not None and _PID.fullmatch(pid.strip()) else None
        label = None
        if cat is not None:
            label = CATEGORIES.get(_SPACES.sub(" ", cat.replace("&", "and").strip()).lower())
        cat_cat = catalogue.get(product_id)
        category = cat_cat or label
        if reason is None and category is None:
            reason = "unknown_category"

        if reason is not None:
            h = hashlib.sha256(ln.encode("utf-8")).hexdigest()
            quarantine.append((h, reason, sanitise_for_storage(ln), name, line_no, landed_at))
            continue

        price, price_status = _price(price_raw, cur_raw)
        city_clean = _blank(_CITY_SUFFIX.sub("", city)) if city is not None else None
        events.append((
            eid, ts, etype, category,
            "catalogue" if cat_cat else ("label" if label else None),
            bool(cat_cat and label and cat_cat != label),
            _blank(session), _blank(customer), product_id, qty, price, price_status,
            _blank(device), city_clean, etype_raw, cat, name, line_no, landed_at))
    return events, quarantine, (name, landed_at, bool(headers), data_lines), len(headers)
