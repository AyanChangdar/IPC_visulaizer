import unittest

from synchronization_lab import run_producer_consumer, run_race_condition


class TestSynchronizationLab(unittest.TestCase):
    def test_bounded_fifo_and_wraparound(self):
        result = run_producer_consumer(items=30, capacity=3)
        self.assertEqual(result.produced, list(range(30)))
        self.assertEqual(result.consumed, result.produced)
        self.assertLessEqual(result.peak_occupancy, 3)
        self.assertEqual(result.final_occupancy, 0)
        self.assertEqual(len(result.history), 60)
        self.assertEqual([e["sequence"] for e in result.history], list(range(1, 61)))

    def test_capacity_one(self):
        result = run_producer_consumer(items=10, capacity=1)
        self.assertEqual(result.peak_occupancy, 1)
        self.assertEqual(result.consumed, list(range(10)))

    def test_reproducible_race_and_mutex(self):
        result = run_race_condition(workers=4, iterations=20)
        self.assertEqual(result.expected, 80)
        self.assertEqual(result.unsynchronized, 20)
        self.assertEqual(result.synchronized, 80)
        self.assertEqual(result.lost_updates, 60)

    def test_configuration_validation(self):
        for kwargs in ({"items": 0}, {"capacity": 0}, {"capacity": 65}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                run_producer_consumer(**kwargs)
        for kwargs in ({"workers": 1}, {"iterations": 0}, {"timeout": float("nan")}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                run_race_condition(**kwargs)


if __name__ == "__main__":
    unittest.main()
