"""Verify expiring leases against SQLite and the two-worker command."""

import concurrent.futures
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

from leases import acquire, active_owner, initialize, release, renew

PROJECT = Path(__file__).resolve().parents[1]
JOB = "daily-report"


class LeaseTests(unittest.TestCase):
    """Exercise ownership changes using a fresh SQLite database for each test."""

    def setUp(self):
        """Create a private database with no active leases."""
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.directory / "leases #demo?.sqlite"
        initialize(self.path)

    def test_expiry_allows_takeover_at_exact_boundary(self):
        """Reject an early contender and grant one at the first expired instant."""
        first = acquire(self.path, JOB, "A", now_ms=0, ttl_ms=10)
        self.assertIsNotNone(first)
        self.assertIsNone(acquire(self.path, JOB, "B", now_ms=9, ttl_ms=10))
        self.assertEqual(active_owner(self.path, JOB, now_ms=9), ("A", 10))
        self.assertIsNone(active_owner(self.path, JOB, now_ms=10))
        self.assertFalse(renew(self.path, JOB, first, now_ms=10, ttl_ms=10))
        self.assertFalse(release(self.path, JOB, first, now_ms=10))
        second = acquire(self.path, JOB, "B", now_ms=10, ttl_ms=10)
        self.assertIsNotNone(second)
        self.assertNotEqual(first, second)
        self.assertEqual(active_owner(self.path, JOB, now_ms=10), ("B", 20))

    def test_reacquisition_under_same_name_replaces_the_token(self):
        """Bind renewal and release to the lease token even when worker names match."""
        first = acquire(self.path, JOB, "A", now_ms=0, ttl_ms=10)
        second = acquire(self.path, JOB, "A", now_ms=10, ttl_ms=10)
        self.assertNotEqual(first, second)
        self.assertFalse(release(self.path, JOB, first, now_ms=11))
        self.assertFalse(renew(self.path, JOB, first, now_ms=11, ttl_ms=100))
        self.assertEqual(active_owner(self.path, JOB, now_ms=11), ("A", 20))
        self.assertTrue(release(self.path, JOB, second, now_ms=11))
        self.assertFalse(release(self.path, JOB, second, now_ms=11))
        self.assertIsNone(active_owner(self.path, JOB, now_ms=11))

    def test_current_owner_can_extend_and_release(self):
        """Keep longer deadlines intact and accept valid operations beyond the old deadline."""
        token = acquire(self.path, JOB, "A", now_ms=0, ttl_ms=10)
        self.assertTrue(renew(self.path, JOB, token, now_ms=3, ttl_ms=10))
        self.assertTrue(renew(self.path, JOB, token, now_ms=4, ttl_ms=2))
        self.assertEqual(active_owner(self.path, JOB, now_ms=12), ("A", 13))
        self.assertTrue(release(self.path, JOB, token, now_ms=12))
        self.assertIsNone(active_owner(self.path, JOB, now_ms=12))

    def test_other_job_keeps_its_own_lease(self):
        """Require both the job and its matching token before changing a lease."""
        report = acquire(self.path, JOB, "A", now_ms=0, ttl_ms=10)
        index = acquire(self.path, "refresh-index", "B", now_ms=0, ttl_ms=15)
        self.assertIsNotNone(index)
        self.assertNotEqual(report, index)
        self.assertFalse(release(self.path, "refresh-index", report, now_ms=1))
        self.assertFalse(renew(self.path, "refresh-index", report, now_ms=1, ttl_ms=30))
        self.assertTrue(release(self.path, JOB, report, now_ms=1))
        self.assertEqual(active_owner(self.path, "refresh-index", now_ms=1), ("B", 15))

    def test_two_contenders_at_expiry_get_one_lease(self):
        """Allow one acquisition when two SQLite connections race for the same expired job."""
        token = acquire(self.path, JOB, "A", now_ms=0, ttl_ms=10)
        self.assertIsNotNone(token)
        barrier = threading.Barrier(2, timeout=5)

        def compete(owner: str) -> str | None:
            """Try to claim the expired job alongside the other contender."""
            barrier.wait()
            return acquire(self.path, JOB, owner, now_ms=10, ttl_ms=10)

        owners = ("B", "C")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            tokens = list(pool.map(compete, owners))
        granted = [(owner, token) for owner, token in zip(owners, tokens) if token is not None]
        self.assertEqual(len(granted), 1)
        winner, current_token = granted[0]
        self.assertEqual(active_owner(self.path, JOB, now_ms=10), (winner, 20))
        self.assertTrue(release(self.path, JOB, current_token, now_ms=10))

    def test_invalid_duration_leaves_no_lease(self):
        """Reject a zero duration and an overflowing deadline before writing."""
        for now_ms, ttl_ms in ((0, 0), (2**63 - 1, 1)):
            with self.subTest(now_ms=now_ms, ttl_ms=ttl_ms):
                with self.assertRaises(ValueError):
                    acquire(self.path, JOB, "A", now_ms, ttl_ms)
        self.assertIsNone(active_owner(self.path, JOB, now_ms=0))

    def test_demo_matches_observed_owner_after_stale_release(self):
        """Run the command and compare its SQLite-backed trace with the expected handoff."""
        result = subprocess.run(
            [sys.executable, "-B", str(PROJECT / "src"), "demo"],
            cwd=self.directory,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertEqual(result.stdout, (PROJECT / "examples" / "expected.txt").read_text())
