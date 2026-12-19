"""
rules.py - limits and policies shared by the streaming job, the poller and the
tests. Plain Python (no Spark), so it can be unit-tested anywhere.

Limits (why they exist): every value the database stores has a type or a CHECK
constraint. A line that passes the parser but breaks one of those would fail its
batch with the same error on every restart, and every later file would wait
behind it (a "poison" batch). So anything the database would refuse is decided
here first: the line is quarantined, or the damaged side field is flagged.
"""

# A NUL character cannot be stored in PostgreSQL text: the whole line is quarantined,
# and the stored copy has it replaced (the line hash is taken from the original).
NUL = "\x00"
NUL_REPLACEMENT = "�"

# Largest plausible quantity on one event. The real feed's maximum is 5 (2026-12-18).
# Above it the line is quarantined (implausible_quantity): such a number is a data
# error, and it could overflow the scoreboard's purchase value (numeric(16,2)).
MAX_QUANTITY = 10_000

# Largest plausible unit price in GHS. The real feed's maximum is 6,318.49 (2026-12-18).
# Above it the event is KEPT and the price flagged unknown (price_status
# implausible_price), like any other damaged side field: dropping the event would
# undercount purchases. With both limits, one event adds at most GHS 1e10 to a cell,
# far inside numeric(16,2).
MAX_UNIT_PRICE_GHS = 1_000_000

# The only categories shopper_events accepts (its CHECK constraint, sql/001_schema.sql).
ALLOWED_CATEGORIES = ("Phones and Accessories", "Appliances", "Fashion", "Groceries")


def sanitise_for_storage(raw_line: str) -> str:
    """The stored copy of a quarantined line: NUL characters replaced."""
    return raw_line.replace(NUL, NUL_REPLACEMENT)


class RestartPolicy:
    """When the streaming query fails: restart from the checkpoint, or give up.

    Two rules, both reachable with the back-off below:
      * no progress: `max_consecutive` failures in a row with no batch committed in
        between. A batch that fails the same way every time (a poison batch, a
        permission error) ends the job with a clear status instead of looping.
      * flapping: more than `max_in_window` failures within `window_s`, even if
        batches commit in between.
    Back-off: 5 s, 10 s, 15 s ... capped at 60 s.
    """

    def __init__(self, max_consecutive: int = 6, max_in_window: int = 10, window_s: int = 600):
        self.max_consecutive = max_consecutive
        self.max_in_window = max_in_window
        self.window_s = window_s
        self.failures = []           # times of recent failures
        self.consecutive = 0         # failures since the last committed batch
        self._commits_at_last_failure = None

    def on_failure(self, now: float, commits_so_far: int):
        """Returns (give_up: bool, reason: str | None, sleep_s: int)."""
        if self._commits_at_last_failure is not None and commits_so_far > self._commits_at_last_failure:
            self.consecutive = 0     # batches committed since the last failure: progress
        self._commits_at_last_failure = commits_so_far
        self.consecutive += 1
        self.failures = [t for t in self.failures if now - t < self.window_s] + [now]
        if self.consecutive >= self.max_consecutive:
            return True, f"{self.consecutive} failures in a row with no batch committed", 0
        if len(self.failures) > self.max_in_window:
            return True, f"{len(self.failures)} failures within {self.window_s} s", 0
        return False, None, min(5 * self.consecutive, 60)
