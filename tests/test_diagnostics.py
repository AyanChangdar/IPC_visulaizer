import unittest

from diagnostics import (
    Diagnostics, LockAcquired, LockCancelled, LockReleased,
    LockRequested, LockWait, find_deadlock_components,
)


class TestDiagnostics(unittest.TestCase):
    def test_original_two_lock_demo(self):
        d = Diagnostics()
        d.record_wait(LockWait(2, "A", "B"))
        self.assertEqual(d.blocked, [])
        d.record_wait(LockWait(3, "B", "A"))
        self.assertEqual(d.blocked, [2, 3])
        self.assertEqual(d.cycles, [[2, 3]])
        self.assertIn("P2 owns Lock A and waits for Lock B", d.alert)
        self.assertIn("P3 owns Lock B and waits for Lock A", d.alert)

    def test_multiple_independent_cycles(self):
        d = Diagnostics()
        for event in (
            LockWait(0, "A", "B"), LockWait(1, "B", "A"),
            LockWait(2, "C", "D"), LockWait(3, "D", "E"),
            LockWait(4, "E", "C"),
            LockWait(5, "F", "A"),
        ):
            d.record_wait(event)
        self.assertEqual(d.cycles, [[0, 1], [2, 3, 4]])
        self.assertEqual(d.blocked, [0, 1, 2, 3, 4])
        self.assertNotIn("P5", d.alert)

    def test_acyclic_requests(self):
        d = Diagnostics()
        for event in (
            LockAcquired(0, "A"), LockAcquired(1, "B"),
            LockRequested(0, "B"), LockRequested(1, "C"),
        ):
            d.record(event)
        self.assertEqual(d.wait_for_graph(), {0: {1}, 1: set()})
        self.assertEqual(d.cycles, [])
        self.assertEqual(d.alert, "")

    def test_dynamic_lock_acquire_release_and_cancel(self):
        d = Diagnostics()
        for event in (
            LockAcquired(0, "A"), LockAcquired(1, "B"),
            LockRequested(0, "B"), LockRequested(1, "A"),
        ):
            d.record(event)
        self.assertEqual(d.cycles, [[0, 1]])
        d.record(LockCancelled(1, "A"))
        self.assertEqual(d.cycles, [])
        d.record(LockReleased(1, "B"))
        d.record(LockAcquired(0, "B"))
        self.assertEqual(d.owners, {"A": 0, "B": 0})
        self.assertEqual(d.requests, {})

    def test_legacy_wait_replacement(self):
        d = Diagnostics()
        d.record_wait(LockWait(0, "A", "B"))
        d.record_wait(LockWait(0, "A", "C"))
        self.assertEqual(d.requests, {0: {"C"}})

    def test_self_deadlock(self):
        d = Diagnostics()
        d.record(LockAcquired(0, "A"))
        d.record(LockRequested(0, "A"))
        self.assertEqual(d.cycles, [[0]])
        self.assertEqual(d.blocked, [0])

    def test_worker_removal(self):
        d = Diagnostics()
        d.record_wait(LockWait(0, "A", "B"))
        d.record_wait(LockWait(1, "B", "A"))
        d.retain_workers({0})
        self.assertNotIn("B", d.owners)
        self.assertNotIn(1, d.requests)
        self.assertEqual(d.cycles, [])
        self.assertEqual(d.alert, "")

    def test_multiple_resources_and_late_release(self):
        d = Diagnostics()
        d.record(LockAcquired(0, "A"))
        d.record(LockAcquired(0, "B"))
        d.record(LockAcquired(1, "A"))
        d.record(LockReleased(0, "A"))
        self.assertEqual(d.owners, {"A": 1, "B": 0})

    def test_scc_components(self):
        graph = {
            0: {1}, 1: {2}, 2: {0, 3},
            3: {4}, 4: {3}, 5: {0}, 6: {6}, 7: set(),
        }
        self.assertEqual(find_deadlock_components(graph), [[0, 1, 2], [3, 4], [6]])
        self.assertEqual(find_deadlock_components({}), [])


if __name__ == "__main__":
    unittest.main()
