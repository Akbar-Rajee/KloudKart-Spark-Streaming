"""Unit tests for jobs/common/rules.py (plain Python: no Spark, no database).

Run from the repo root:  python -m unittest discover -s tests -v
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from common.rules import NUL, NUL_REPLACEMENT, RestartPolicy, sanitise_for_storage  # noqa: E402


class RestartPolicyTest(unittest.TestCase):
    def test_a_batch_that_always_fails_ends_the_job(self):
        """The old rule (20 restarts in 600 s) could never be reached with its own
        back-off; a batch failing every time looped for ever. Now it stops."""
        p = RestartPolicy(max_consecutive=6, max_in_window=10, window_s=600)
        t, decisions = 0.0, []
        for _ in range(10):
            give_up, why, wait = p.on_failure(t, commits_so_far=0)
            decisions.append(give_up)
            if give_up:
                break
            t += wait + 1            # the restart itself takes a moment
        self.assertEqual(decisions, [False] * 5 + [True])
        self.assertIn("in a row", why)

    def test_progress_between_failures_resets_the_count(self):
        p = RestartPolicy(max_consecutive=3, max_in_window=100, window_s=600)
        commits = 0
        for i in range(10):          # fails, but commits batches in between every time
            commits += 5
            give_up, _, _ = p.on_failure(i * 100.0, commits)
            self.assertFalse(give_up)
        self.assertEqual(p.consecutive, 1)

    def test_flapping_with_progress_still_gives_up(self):
        p = RestartPolicy(max_consecutive=100, max_in_window=4, window_s=600)
        results = [p.on_failure(i * 10.0, commits_so_far=i)[0] for i in range(5)]
        self.assertEqual(results, [False, False, False, False, True])

    def test_window_forgets_old_failures(self):
        p = RestartPolicy(max_consecutive=100, max_in_window=2, window_s=60)
        for i in range(10):          # one failure every 100 s: never more than 1 in a window
            self.assertFalse(p.on_failure(i * 100.0, commits_so_far=i)[0])

    def test_back_off_grows_and_is_capped(self):
        p = RestartPolicy(max_consecutive=100, max_in_window=100, window_s=1)
        waits = [p.on_failure(i * 1000.0, commits_so_far=0)[2] for i in range(14)]
        self.assertEqual(waits[:3], [5, 10, 15])
        self.assertEqual(max(waits), 60)


class StorageTest(unittest.TestCase):
    def test_nul_is_replaced_and_nothing_else_changes(self):
        self.assertEqual(sanitise_for_storage(f"e-1,{NUL},x"), f"e-1,{NUL_REPLACEMENT},x")
        self.assertEqual(sanitise_for_storage("plain, line"), "plain, line")


if __name__ == "__main__":
    unittest.main()
