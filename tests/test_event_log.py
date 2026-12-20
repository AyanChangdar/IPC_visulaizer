import io
import unittest

from event_log import EventLog


class TestEventLog(unittest.TestCase):

    def test_bounded_timeline(self):
        log = EventLog(capacity=2000)
        self.addCleanup(log.close)

        for index in range(2500):
            log.append(f"Event {index}\n")

        self.assertEqual(log.total_lines, 2500)

        lines = log.recent_text.splitlines()

        self.assertEqual(len(lines), 2001)
        self.assertIn("500 older log lines hidden", lines[0])
        self.assertEqual(lines[1], "Event 500")
        self.assertEqual(lines[-1], "Event 2499")

    def test_complete_export(self):
        log = EventLog(capacity=10)
        self.addCleanup(log.close)

        expected = "".join(
            f"Event {index}\n" for index in range(100)
        )

        log.append(expected)

        output = io.StringIO()
        log.write_to(output)

        self.assertEqual(output.getvalue(), expected)

        log.append("Final event\n")

        output = io.StringIO()
        log.write_to(output)

        self.assertEqual(
            output.getvalue(),
            expected + "Final event\n"
        )

    def test_clear_log(self):
        log = EventLog(capacity=10)
        self.addCleanup(log.close)

        log.append("Old event\n")
        log.clear()
        log.append("New event\n")

        self.assertEqual(log.total_lines, 1)
        self.assertEqual(log.recent_text, "New event\n")

        output = io.StringIO()
        log.write_to(output)

        self.assertEqual(output.getvalue(), "New event\n")


if __name__ == "__main__":
    unittest.main()
