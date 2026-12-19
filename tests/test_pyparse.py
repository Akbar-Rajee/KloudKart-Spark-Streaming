"""Unit tests for the parsing rules, through the plain-Python parser (jobs/common/pyparse.py).

The Spark parser applies the same rules; tests/spark_parity_check.py proves the two
agree line for line (it needs Spark, so it runs in the container).

Run from the repo root:  python -m unittest discover -s tests -v
"""
import hashlib
import sys
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from common.pyparse import parse_file  # noqa: E402
from common.rules import NUL, NUL_REPLACEMENT  # noqa: E402

HEADER = "event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city"
LANDED = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
CATALOGUE = {101: "Fashion"}


def line(eid="e-00000000000a1", qty="1", price="10.00", cur="GHS", etype="purchase"):
    return f"{eid},2026-12-18 11:59:00,s-1,c-1,101,Fashion,{etype},{qty},{price},{cur},ios,Accra"


def parse(*lines):
    events, quarantine, file_row, headers = parse_file("events_t.csv", "\n".join([HEADER, *lines]) + "\n",
                                                       LANDED, CATALOGUE)
    return events, quarantine


class QuarantineRulesTest(unittest.TestCase):
    def test_a_normal_line_is_an_event(self):
        events, quarantine = parse(line())
        self.assertEqual((len(events), len(quarantine)), (1, 0))

    def test_nul_line_is_quarantined_with_a_storable_copy(self):
        bad = line().replace("Accra", f"Ac{NUL}cra")
        events, quarantine = parse(bad)
        self.assertEqual(events, [])
        h, reason, raw, *_ = quarantine[0]
        self.assertEqual(reason, "contains_nul")
        self.assertNotIn(NUL, raw)                                  # PostgreSQL can store it
        self.assertIn(NUL_REPLACEMENT, raw)
        self.assertEqual(h, hashlib.sha256(bad.encode("utf-8")).hexdigest())   # hash of the original

    def test_huge_quantity_is_quarantined(self):
        _, quarantine = parse(line(qty="2147483647"))
        self.assertEqual(quarantine[0][1], "implausible_quantity")

    def test_quantity_at_the_limit_is_kept(self):
        events, _ = parse(line(qty="10000"))
        self.assertEqual(len(events), 1)

    def test_rules_are_applied_in_order(self):
        # truncated AND a bad quantity: the first rule in the documented order wins
        _, quarantine = parse(",".join(line(qty="0").split(",")[:8]))
        self.assertEqual(quarantine[0][1], "truncated_row")


class PriceRulesTest(unittest.TestCase):
    def price_of(self, price, cur="GHS"):
        events, _ = parse(line(price=price, cur=cur))
        return events[0][10], events[0][11]                         # unit_price_ghs, price_status

    def test_implausible_price_keeps_the_event_with_price_unknown(self):
        self.assertEqual(self.price_of("2000000.00"), (None, "implausible_price"))

    def test_price_at_the_limit_is_kept(self):
        self.assertEqual(self.price_of("1000000.00"), (Decimal("1000000.00"), "ok"))

    def test_pesewas_are_judged_after_conversion(self):
        # 150,000,000 pesewas = GHS 1,500,000: over the limit once converted
        self.assertEqual(self.price_of("150000000", cur="GHp"), (None, "implausible_price"))
        self.assertEqual(self.price_of("24000", cur="GHp"), (Decimal("240.00"), "pesewas_converted"))

    def test_price_too_long_for_the_column_is_corrupt_text_even_with_a_bad_currency(self):
        # same as Spark: try_cast to decimal(14,2) fails first
        self.assertEqual(self.price_of("1234567890123", cur="USD"), (None, "corrupt_text"))


if __name__ == "__main__":
    unittest.main()
