"""Manually step real destination-addressed IPC workers and inspect inboxes."""

from dataclasses import asdict
import argparse
import json
import multiprocessing as mp
import os
import time
from collections import deque

from ipc_engine import PipeChannel, QueueChannel, SharedMemoryChannel


CHANNELS = {"pipe": PipeChannel, "queue": QueueChannel, "shared": SharedMemoryChannel}


def _worker(index, channel, connection):
    try:
        connection.send((True, os.getpid()))
        while True:
            command, args = connection.recv()
            if command == "stop":
                return

            try:
                if command == "send":
                    dst, data = args
                    value = channel.send(index, dst, data)
                elif command == "receive":
                    deadline = time.monotonic() + args[0]
                    while True:
                        message = channel.recv(index)
                        if message is not None:
                            value = {
                                **asdict(message),
                                "latency_ms": (time.perf_counter() - message.timestamp) * 1000,
                            }
                            break
                        if time.monotonic() >= deadline:
                            value = None
                            break
                        time.sleep(0.001)
                else:
                    raise ValueError("Unknown inspector command")
                connection.send((True, value))
            except Exception as exc:
                connection.send((False, f"{type(exc).__name__}: {exc}"))
    except (EOFError, BrokenPipeError):
        pass
    finally:
        # On explicit session shutdown, outstanding Queue payloads are discarded.
        # Prevent a queue feeder from blocking child exit on unread messages.
        if isinstance(channel, QueueChannel):
            for inbox in channel.queues:
                inbox.cancel_join_thread()
        connection.close()


class InspectorSession:
    """Single-caller, manual IPC session with one spawned worker per logical ID.

    Queue depth is an accepted-minus-received ledger, not OS Queue.qsize().
    Shared Memory additionally exposes real protected ring-buffer metadata.
    """

    queue_capacity = 64
    max_payload_bytes = 1024

    def __init__(self, mechanism="shared", workers=4, command_timeout=5):
        if mechanism not in CHANNELS:
            raise ValueError("Unknown IPC mechanism")
        if type(workers) is not int or not 2 <= workers <= 20:
            raise ValueError("workers must be an integer from 2 to 20")
        if type(command_timeout) not in (int, float) or not 1 <= command_timeout <= 60:
            raise ValueError("command_timeout must be between 1 and 60 seconds")
        self.mechanism = mechanism
        self.workers = workers
        self.command_timeout = command_timeout
        self.pending = [[] for _ in range(workers)]
        self.history = deque(maxlen=2000)
        self.accepted = self.delivered = self.retries = 0
        self._closed = False
        self._ctx = mp.get_context("spawn")
        self._channel = CHANNELS[mechanism](workers, self._ctx)
        self._processes = []
        self._connections = []
        self.pids = []

        try:
            for index in range(workers):
                parent, child = self._ctx.Pipe(duplex=True)
                self._connections.append(parent)
                process = self._ctx.Process(target=_worker, args=(index, self._channel, child))
                self._processes.append(process)
                try:
                    process.start()
                finally:
                    child.close()
            for index in range(workers):
                self.pids.append(self._response(index))
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def _validate_id(self, index):
        if type(index) is not int or not 0 <= index < self.workers:
            raise ValueError(f"Invalid process ID: {index}")

    def _ensure_open(self):
        if self._closed:
            raise RuntimeError("Inspector session is closed")

    def _response(self, index):
        connection = self._connections[index]
        if not connection.poll(self.command_timeout):
            raise TimeoutError(f"P{index} did not respond")
        success, result = connection.recv()
        if not success:
            raise RuntimeError(result)
        return result

    def _call(self, index, command, *args):
        self._ensure_open()
        try:
            self._connections[index].send((command, args))
            return self._response(index)
        except BaseException:
            # A timed-out or failed endpoint cannot safely be reused.
            self.close()
            raise

    def send(self, src, dst, data):
        self._ensure_open()
        self._validate_id(src)
        self._validate_id(dst)
        if not isinstance(data, str) or len(data.encode("utf-8")) > self.max_payload_bytes:
            raise ValueError("Payload must be text of at most 1024 UTF-8 bytes")

        entry = {"src": src, "dst": dst, "data": data}
        if self.mechanism == "queue" and len(self.pending[dst]) >= self.queue_capacity:
            accepted = False
        else:
            accepted = self._call(src, "send", dst, data)

        if accepted:
            self.pending[dst].append(entry)
            self.accepted += 1
            self.history.append({"event": "accepted", **entry})
        else:
            self.retries += 1
            self.history.append({"event": "backpressure", **entry})
        return accepted

    def receive(self, dst, wait_seconds=0.25):
        self._ensure_open()
        self._validate_id(dst)
        if type(wait_seconds) not in (int, float) or not 0 <= wait_seconds <= 0.5:
            raise ValueError("wait_seconds must be between 0 and 0.5")
        message = self._call(dst, "receive", wait_seconds)
        if message is None:
            return None

        key = {field: message[field] for field in ("src", "dst", "data")}
        try:
            self.pending[dst].remove(key)
        except ValueError as exc:
            self.close()
            raise RuntimeError("Received message not present in inspector ledger") from exc
        self.delivered += 1
        self.history.append({"event": "received", **message})
        return message

    def snapshot(self):
        self._ensure_open()
        capacity = {"pipe": 1, "queue": self.queue_capacity, "shared": 64}[self.mechanism]
        inboxes = [
            {
                "index": i, "pid": self.pids[i],
                "pending_count": len(messages), "capacity": capacity,
                "accepted_pending": [dict(message) for message in messages],
            }
            for i, messages in enumerate(self.pending)
        ]

        if self.mechanism == "shared":
            for record, inbox in zip(inboxes, self._channel.inboxes):
                with inbox.lock:
                    head, count = inbox.head.value, inbox.count.value
                    occupied = {}
                    for offset in range(count):
                        slot = (head + offset) % inbox.capacity
                        start = slot * inbox.message_bytes
                        occupied[slot] = {
                            "src": inbox.sources[slot],
                            "bytes": inbox.lengths[slot],
                            "data": bytes(
                                inbox.data[start:start + inbox.lengths[slot]]
                            ).decode("utf-8"),
                        }
                    record.update({
                        "head": head,
                        "tail": (head + count) % inbox.capacity,
                        "actual_count": count,
                        "slots": [
                            {"index": slot, "message": occupied.get(slot)}
                            for slot in range(inbox.capacity)
                        ],
                    })
        return {
            "mechanism": self.mechanism,
            "accepted": self.accepted,
            "delivered": self.delivered,
            "retries": self.retries,
            "inboxes": inboxes,
            "history": [dict(event) for event in self.history],
        }

    def close(self):
        if self._closed:
            return
        self._closed = True

        for connection in self._connections:
            try:
                connection.send(("stop", ()))
            except (OSError, EOFError):
                pass
            finally:
                connection.close()

        deadline = time.monotonic() + 1
        for process in self._processes:
            if process.pid is not None:
                process.join(timeout=max(0, deadline - time.monotonic()))
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=2)
                    if process.is_alive():
                        process.kill()
                        process.join()
            process.close()
        self._channel.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ipc", choices=tuple(CHANNELS), default="shared")
    args = parser.parse_args()
    with InspectorSession(args.ipc, 3) as session:
        session.send(0, 1, "Hello from P0")
        session.send(2, 1, "Hello from P2")
        before = session.snapshot()
        received = session.receive(1)
        after = session.snapshot()
        print(json.dumps({"before_receive": before, "received": received,
                          "after_receive": after}, indent=2))


if __name__ == "__main__":
    mp.freeze_support()
    main()
