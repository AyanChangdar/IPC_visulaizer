import unittest

from deadlock_scenario import run_scenario


class TestDeadlockScenario(unittest.TestCase):
    def test_two_lock_recovery(self):
        result = run_scenario((2,), timeout=20)
        self.assertEqual(result.detected_components, [[0, 1]])
        self.assertEqual(result.victims, [1])
        self.assertEqual(result.cancelled_workers, [1])
        self.assertEqual(result.completed_workers, [0])
        self.assertEqual(result.remaining_blocked, [])

    def test_independent_cycles_recover(self):
        result = run_scenario((2, 3), timeout=20)
        self.assertEqual(result.detected_components, [[0, 1], [2, 3, 4]])
        self.assertEqual(result.victims, [1, 4])
        self.assertEqual(result.cancelled_workers, [1, 4])
        self.assertEqual(result.completed_workers, [0, 2, 3])
        self.assertEqual(result.remaining_blocked, [])
        self.assertEqual(sum(e["event"] == "RecoveryRequested" for e in result.history), 2)

    def test_self_deadlock_recovery(self):
        result = run_scenario((1,), timeout=20)
        self.assertEqual(result.detected_components, [[0]])
        self.assertEqual(result.cancelled_workers, [0])
        self.assertEqual(result.completed_workers, [])
        self.assertEqual(result.remaining_blocked, [])

    def test_invalid_configuration(self):
        for sizes in ((), (0,), (True,), (11, 10), (-1,), (2.5,)):
            with self.subTest(sizes=sizes), self.assertRaises(ValueError):
                run_scenario(sizes)
        with self.assertRaises(ValueError):
            run_scenario((2,), timeout=float("nan"))


if __name__ == "__main__":
    unittest.main()
