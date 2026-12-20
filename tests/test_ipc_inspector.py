import unittest

from ipc_inspector import InspectorSession


class TestIPCInspector(unittest.TestCase):
    def test_all_transports_and_custom_delivery(self):
        for mechanism in ("pipe", "queue", "shared"):
            with self.subTest(mechanism=mechanism):
                with InspectorSession(mechanism, 3) as session:
                    self.assertEqual(len(set(session.pids)), 3)
                    self.assertTrue(session.send(0, 1, "custom ☃"))
                    self.assertEqual(session.snapshot()["inboxes"][1]["pending_count"], 1)
                    self.assertIsNone(session.receive(2, 0))
                    message = session.receive(1)
                    self.assertEqual((message["src"], message["dst"], message["data"]),
                                     (0, 1, "custom ☃"))
                    self.assertGreaterEqual(message["latency_ms"], 0)
                    self.assertEqual(session.snapshot()["inboxes"][1]["pending_count"], 0)
                    self.assertEqual(session.delivered, 1)

    def test_shared_memory_actual_slots(self):
        with InspectorSession("shared", 2) as session:
            for i in range(64):
                self.assertTrue(session.send(0, 1, str(i)))
            self.assertFalse(session.send(0, 1, "extra"))
            row = session.snapshot()["inboxes"][1]
            self.assertEqual(row["actual_count"], 64)
            self.assertEqual(row["slots"][0]["message"]["data"], "0")
            self.assertEqual(session.receive(1)["data"], "0")
            self.assertTrue(session.send(0, 1, "extra"))
            row = session.snapshot()["inboxes"][1]
            self.assertEqual(row["head"], 1)
            self.assertEqual(row["slots"][0]["message"]["data"], "extra")

    def test_pipe_credits_and_queue_ledger_limit(self):
        with InspectorSession("pipe", 2) as session:
            self.assertTrue(session.send(0, 1, "a"))
            self.assertFalse(session.send(0, 1, "b"))
            self.assertEqual(session.receive(1)["data"], "a")
            self.assertTrue(session.send(0, 1, "b"))
        with InspectorSession("queue", 2) as session:
            for i in range(64):
                self.assertTrue(session.send(0, 1, str(i)))
            self.assertFalse(session.send(0, 1, "full"))
            self.assertEqual(session.snapshot()["inboxes"][1]["pending_count"], 64)
            self.assertEqual(session.receive(1)["data"], "0")
            self.assertTrue(session.send(0, 1, "new"))

    def test_invalid_input_and_closed_session(self):
        with self.assertRaises(ValueError):
            InspectorSession("unknown")
        with InspectorSession("shared", 2) as session:
            with self.assertRaises(ValueError):
                session.send(0, -1, "bad")
            with self.assertRaises(ValueError):
                session.send(0, 1, "☃" * 400)
        with self.assertRaises(RuntimeError):
            session.snapshot()


if __name__ == "__main__":
    unittest.main()
