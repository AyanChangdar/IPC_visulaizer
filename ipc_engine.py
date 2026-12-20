
"""Destination-addressed multiprocessing channels for the simulator."""

import multiprocessing as mp
import time
from dataclasses import dataclass
from queue import Empty
from typing import Optional


@dataclass
class Message:
    src: int
    dst: int
    data: str
    timestamp: float


class IPCChannel:
    """Each worker reads its own inbox. A false send result means retry later."""

    @staticmethod
    def _validate_process_id(pid, num_procs):
        """Reject invalid process IDs before accessing an inbox."""
        if type(pid) is not int or not 0 <= pid < num_procs:
            raise ValueError(f"Invalid process ID: {pid}")

    def send(self, src: int, dst: int, data: str) -> bool:
        raise NotImplementedError

    def recv(self, dst: int) -> Optional[Message]:
        raise NotImplementedError

    def status(self) -> str:
        return f"{self.type_name()}: addressed inboxes"

    def type_name(self) -> str:
        raise NotImplementedError

    def close(self):
        """Release parent-owned resources once the workers have exited."""



class PipeChannel(IPCChannel):
    """Destination-addressed pipes with bounded in-flight messages."""

    message_bytes = 1024

    def __init__(self, num_procs, context=None):
        ctx = context or mp.get_context()

        self.pipes = [
            ctx.Pipe(duplex=False)
            for _ in range(num_procs)
        ]

        # Limit each destination to one outstanding message.
        self.credits = [
            ctx.BoundedSemaphore(1)
            for _ in range(num_procs)
        ]

    def send(self, src, dst, data):
        self._validate_process_id(src, len(self.pipes))
        self._validate_process_id(dst, len(self.pipes))

        if len(data.encode("utf-8")) > self.message_bytes:
            raise ValueError(
                f"Pipe messages are limited to "
                f"{self.message_bytes} bytes"
            )

        if not self.credits[dst].acquire(False):
            return False

        try:
            self.pipes[dst][1].send(
                Message(src, dst, data, time.perf_counter())
            )
        except Exception:
            self.credits[dst].release()
            raise

        return True

    def recv(self, dst):
        self._validate_process_id(dst, len(self.pipes))

        reader = self.pipes[dst][0]

        if not reader.poll():
            return None

        message = reader.recv()
        self.credits[dst].release()

        return message

    def close(self):
        for reader, writer in self.pipes:
            reader.close()
            writer.close()

    def type_name(self):
        return "Pipe"


class QueueChannel(IPCChannel):
    def __init__(self, num_procs, context=None):
        ctx = context or mp.get_context()
        self.queues = [ctx.Queue() for _ in range(num_procs)]

    def send(self, src, dst, data):
        self._validate_process_id(src, len(self.queues))
        self._validate_process_id(dst, len(self.queues))

        self.queues[dst].put(Message(src, dst, data, time.perf_counter()))
        return True

    def recv(self, dst):
        self._validate_process_id(dst, len(self.queues))

        try:
            return self.queues[dst].get_nowait()
        except Empty:
            return None

    def close(self):
        for inbox in self.queues:
            inbox.close()

    def type_name(self):
        return "MsgQueue"


class _SharedInbox:
    capacity = 64
    message_bytes = 1024

    def __init__(self, context):
        self.data = context.RawArray("B", self.capacity * self.message_bytes)
        self.lengths = context.RawArray("i", self.capacity)
        self.sources = context.RawArray("i", self.capacity)
        self.timestamps = context.RawArray("d", self.capacity)
        self.head = context.RawValue("i", 0)
        self.count = context.RawValue("i", 0)
        self.lock = context.Lock()

    def put(self, src, payload):
        with self.lock:
            if self.count.value == self.capacity:
                return False

            slot = (self.head.value + self.count.value) % self.capacity
            offset = slot * self.message_bytes
            self.data[offset:offset + len(payload)] = payload
            self.lengths[slot] = len(payload)
            self.sources[slot] = src
            self.timestamps[slot] = time.perf_counter()
            self.count.value += 1
        return True

    def get(self, dst):
        with self.lock:
            if not self.count.value:
                return None

            slot = self.head.value
            offset = slot * self.message_bytes
            payload = bytes(self.data[offset:offset + self.lengths[slot]])
            message = Message(
                self.sources[slot],
                dst,
                payload.decode(),
                self.timestamps[slot]
            )
            self.head.value = (slot + 1) % self.capacity
            self.count.value -= 1
            return message


class SharedMemoryChannel(IPCChannel):
    def __init__(self, num_procs, context=None):
        ctx = context or mp.get_context()
        self.inboxes = [_SharedInbox(ctx) for _ in range(num_procs)]

    def send(self, src, dst, data):
        self._validate_process_id(src, len(self.inboxes))
        self._validate_process_id(dst, len(self.inboxes))

        payload = data.encode()

        if len(payload) > _SharedInbox.message_bytes:
            raise ValueError(
                f"Shared memory messages are limited to "
                f"{_SharedInbox.message_bytes} bytes"
            )

        return self.inboxes[dst].put(src, payload)

    def recv(self, dst):
        self._validate_process_id(dst, len(self.inboxes))

        return self.inboxes[dst].get(dst)

    def type_name(self):
        return "SharedMem"
