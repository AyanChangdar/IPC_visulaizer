
import multiprocessing as mp
import time
import unittest

from ipc_engine import PipeChannel, QueueChannel, SharedMemoryChannel


WORKERS = 4
SENDS = 12


def exchange(index, channel, barrier, results):
    barrier.wait(timeout=10)
    received = []

    for sequence in range(SENDS):
        dst = (index + 1 + sequence % (WORKERS - 1)) % WORKERS

        retry_deadline = time.monotonic() + 8

        while not channel.send(index, dst, f"{index}:{sequence}"):
            message = channel.recv(index)

            if message is not None:
                received.append(message)

            if time.monotonic() >= retry_deadline:
                raise TimeoutError("IPC send retry timed out")

            time.sleep(0.001)

        message = channel.recv(index)

        if message is not None:
            received.append(message)

    deadline = time.monotonic() + 8

    while len(received) < SENDS and time.monotonic() < deadline:
        message = channel.recv(index)

        if message is None:
            time.sleep(0.001)
        else:
            received.append(message)

    results.put((index, received))


class TestAddressedChannels(unittest.TestCase):

    def check_concurrent_delivery(self, channel_class):
        ctx = mp.get_context("spawn")
        channel = channel_class(WORKERS, ctx)
        results = ctx.Queue()
        barrier = ctx.Barrier(WORKERS)

        workers = [
            ctx.Process(
                target=exchange,
                args=(index, channel, barrier, results)
            )
            for index in range(WORKERS)
        ]

        earliest = time.perf_counter()

        try:
            for worker in workers:
                worker.start()

            observed = dict(
                results.get(timeout=20) for _ in workers
            )

            for worker in workers:
                worker.join(timeout=5)
                self.assertEqual(worker.exitcode, 0)

            latest = time.perf_counter()

            self.assertEqual(set(observed), set(range(WORKERS)))

            for dst, messages in observed.items():
                expected = [
                    (src, f"{src}:{sequence}")
                    for src in range(WORKERS)
                    for sequence in range(SENDS)
                    if (src + 1 + sequence % (WORKERS - 1)) % WORKERS == dst
                ]

                self.assertCountEqual(
                    [(msg.src, msg.data) for msg in messages],
                    expected
                )

                for message in messages:
                    self.assertEqual(message.dst, dst)
                    self.assertLessEqual(
                        earliest, message.timestamp
                    )
                    self.assertLessEqual(
                        message.timestamp, latest
                    )

                self.assertIsNone(channel.recv(dst))

        finally:
            for worker in workers:
                if worker.pid is not None:
                    if worker.is_alive():
                        worker.terminate()

                    worker.join()

                worker.close()

            results.close()
            channel.close()

    def test_pipe_concurrent_delivery(self):
        self.check_concurrent_delivery(PipeChannel)

    def test_queue_concurrent_delivery(self):
        self.check_concurrent_delivery(QueueChannel)

    def test_shared_memory_concurrent_delivery(self):
        self.check_concurrent_delivery(SharedMemoryChannel)

    def test_pipe_backpressure_and_recovery(self):
        """Verify bounded pipe capacity and recovery."""

        channel = PipeChannel(3)

        try:
            # First message occupies the destination inbox.
            self.assertTrue(channel.send(0, 1, "First"))

            # Additional messages must retry.
            self.assertFalse(channel.send(2, 1, "Retry"))

            # Other destination inboxes remain independent.
            self.assertTrue(
                channel.send(0, 2, "Independent")
            )

            self.assertEqual(
                channel.recv(2).data,
                "Independent"
            )

            # Receiving releases the destination credit.
            self.assertEqual(
                channel.recv(1).data,
                "First"
            )

            # Sending becomes possible again.
            self.assertTrue(channel.send(2, 1, "Retry"))

            self.assertEqual(
                channel.recv(1).data,
                "Retry"
            )

            self.assertIsNone(channel.recv(1))

            # Reject oversized payloads.
            with self.assertRaises(ValueError):
                channel.send(0, 1, "x" * 1025)

        finally:
            channel.close()

    def test_shared_memory_backpressure_and_wraparound(self):
        channel = SharedMemoryChannel(WORKERS)
        inbox = channel.inboxes[3]

        contents = [
            f"message {index}\0 with text \u2603"
            for index in range(inbox.capacity)
        ]

        try:
            for data in contents:
                self.assertTrue(channel.send(0, 3, data))

            self.assertFalse(channel.send(1, 3, "retry"))
            self.assertIsNone(channel.recv(2))
            self.assertEqual(channel.recv(3).data, contents[0])
            self.assertTrue(channel.send(1, 3, "retry"))

            self.assertEqual(
                [
                    channel.recv(3).data
                    for _ in contents
                ],
                contents[1:] + ["retry"]
            )

            with self.assertRaises(ValueError):
                channel.send(
                    0,
                    3,
                    "x" * (inbox.message_bytes + 1)
                )

        finally:
            channel.close()

    def test_invalid_process_ids(self):
        """All IPC channels must reject invalid process IDs."""

        channel_classes = (
            PipeChannel,
            QueueChannel,
            SharedMemoryChannel,
        )

        invalid_ids = (
            -1,
            -100,
            2,
            100,
            None,
            "1",
            1.5,
            True,
            False,
        )

        for channel_class in channel_classes:
            with self.subTest(
                channel=channel_class.__name__
            ):
                channel = channel_class(2)

                try:
                    for pid in invalid_ids:

                        with self.subTest(
                            pid=pid,
                            operation="send_source"
                        ):
                            with self.assertRaises(ValueError):
                                channel.send(pid, 0, "test")

                        with self.subTest(
                            pid=pid,
                            operation="send_destination"
                        ):
                            with self.assertRaises(ValueError):
                                channel.send(0, pid, "test")

                        with self.subTest(
                            pid=pid,
                            operation="receive"
                        ):
                            with self.assertRaises(ValueError):
                                channel.recv(pid)

                finally:
                    channel.close()


if __name__ == "__main__":
    unittest.main()
