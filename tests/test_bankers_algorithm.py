import unittest

from bankers_algorithm import Banker, example


class TestBankersAlgorithm(unittest.TestCase):
    def test_canonical_safe_sequence(self):
        banker = example()
        result = banker.safety()
        self.assertTrue(result.safe)
        self.assertEqual(result.sequence, (1, 3, 4, 0, 2))
        self.assertEqual(result.final_work, (10, 5, 7))
        self.assertEqual(result.blocked, ())
        self.assertEqual(len(result.steps), 5)
        self.assertEqual(result.steps[0].work_before, (3, 3, 2))
        self.assertEqual(result.steps[0].work_after, (5, 3, 2))

    def test_need_matrix(self):
        self.assertEqual(
            example().need,
            [[7, 4, 3], [1, 2, 2], [6, 0, 0], [0, 1, 1], [4, 3, 1]],
        )

    def test_unsafe_initial_state(self):
        banker = Banker([0], [[1], [1]], [[2], [2]])
        result = banker.safety()
        self.assertFalse(result.safe)
        self.assertEqual(result.blocked, (0, 1))

    def test_safe_request_commits(self):
        banker = example()
        result = banker.request(1, [1, 0, 2])
        self.assertTrue(result.granted)
        self.assertTrue(result.safety.safe)
        state = banker.snapshot()
        self.assertEqual(state["available"], [2, 3, 0])
        self.assertEqual(state["allocation"][1], [3, 0, 2])
        self.assertEqual(state["need"][1], [0, 2, 0])
        self.assertEqual(state["total"], [10, 5, 7])

    def test_unsafe_request_rolls_back(self):
        banker = example()
        before = banker.snapshot()
        result = banker.request(4, [3, 3, 0])
        self.assertFalse(result.granted)
        self.assertEqual(result.reason, "unsafe_state")
        self.assertFalse(result.safety.safe)
        self.assertEqual(banker.snapshot(), before)

    def test_request_validation_reasons(self):
        banker = example()
        before = banker.snapshot()
        self.assertEqual(banker.request(1, [2, 0, 0]).reason, "exceeds_remaining_need")
        self.assertEqual(banker.request(0, [4, 0, 0]).reason, "insufficient_available")
        self.assertEqual(banker.snapshot(), before)

    def test_release_preserves_total(self):
        banker = example()
        before = banker.snapshot()
        banker.request(1, [1, 0, 2])
        banker.release(1, [1, 0, 2])
        self.assertEqual(banker.snapshot(), before)

    def test_invalid_states_and_requests(self):
        for args in (
            ([], [[0]], [[1]]),
            ([1], [[2]], [[1]]),
            ([1], [[0]], [[2]]),
            ([1], [[0, 0]], [[1]]),
            ([1], [[0]], [[1], [0]]),
            ([True], [[0]], [[1]]),
        ):
            with self.subTest(args=args), self.assertRaises(ValueError):
                Banker(*args)
        banker = example()
        for pid, request in ((-1, [0, 0, 0]), (5, [0, 0, 0]),
                             (True, [0, 0, 0]), (0, [-1, 0, 0]), (0, [1, 0])):
            with self.subTest(pid=pid, request=request), self.assertRaises(ValueError):
                banker.request(pid, request)
        with self.assertRaises(ValueError):
            banker.release(0, [1, 0, 0])

    def test_snapshot_is_independent(self):
        banker = example()
        original = banker.snapshot()
        changed = banker.snapshot()
        changed["available"][0] = 999
        changed["allocation"][0][0] = 999
        changed["maximum"][0][0] = 999
        self.assertEqual(banker.snapshot(), original)


if __name__ == "__main__":
    unittest.main()
