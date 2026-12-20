
"""Bounded event timeline with full log retention."""

import tempfile
from collections import deque
from shutil import copyfileobj


class EventLog:
    def __init__(self, capacity=2000):
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("Log capacity must be a positive integer")

        self.capacity = capacity
        self._lines = deque(maxlen=capacity)
        self._total_lines = 0

        self._file = tempfile.TemporaryFile(
            mode="w+t",
            encoding="utf-8",
        )

    def append(self, text):
        """Store the full event and update the bounded timeline."""

        self._file.write(text)

        lines = text.splitlines(keepends=True)
        self._lines.extend(lines)
        self._total_lines += len(lines)

    def clear(self):
        """Reset logs for a new simulation."""

        self._lines.clear()
        self._total_lines = 0

        self._file.seek(0)
        self._file.truncate(0)

    @property
    def recent_text(self):
        """Return only the latest events for the UI."""

        text = "".join(self._lines)

        if self._total_lines > self.capacity:
            omitted = self._total_lines - self.capacity
            return (
                f"--- {omitted} older log lines hidden ---\n"
                + text
            )

        return text

    @property
    def total_lines(self):
        return self._total_lines

    def write_to(self, destination):
        """Export the complete simulation log."""

        self._file.flush()
        position = self._file.tell()

        try:
            self._file.seek(0)
            copyfileobj(self._file, destination)
        finally:
            self._file.seek(position)

    def close(self):
        """Release temporary log storage."""

        self._file.close()
