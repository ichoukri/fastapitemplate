import os
from collections import deque
from threading import Lock, Semaphore

import json
from datetime import datetime


class SizedLogBuffer:
    """A buffer for storing log messages for the log retrieval API."""

    DEFAULT_MAX_SIZE = 1000

    def __init__(
        self,
        max_readers: int = 20,  # max number of concurrent readers
    ):
        """Initialize the buffer."""

        env_buffer_size = os.getenv("LOG_RETRIEVER_BUFFER_SIZE", None)
        size = self.DEFAULT_MAX_SIZE

        if env_buffer_size is not None:
            env_buffer_size = env_buffer_size.strip()
            if env_buffer_size.isdigit():
                env_buffer_size = int(env_buffer_size)
                if env_buffer_size > 0:
                    size = env_buffer_size

        self._max = size
        self.buffer: deque = deque(maxlen=self._max)
        self._max_readers = max_readers
        self._wlock = Lock()
        self._rsemaphore = Semaphore(max_readers)

    @property
    def max(self) -> int:
        """Get the maximum buffer size."""
        return self._max

    @max.setter
    def max(self, value: int) -> None:
        """Set the maximum buffer size (recreates deque if changed)."""
        if value != self._max:
            # the value should be positive integer or zero (disabled)
            if value <= 0:
                value = self.DEFAULT_MAX_SIZE
            with self._wlock:
                old_data = list(self.buffer)
                self.buffer = deque(old_data[-value:], maxlen=value)
                self._max = value

    def enabled(self) -> bool:
        """Check if the buffer is enabled."""
        return self.max > 0

    def max_size(self) -> int:
        """Get the maximum buffer size."""
        return self.max

    def get_write_lock(self) -> Lock:
        """Get the write lock."""
        return self._wlock

    def write(self, message: str) -> None:
        """Write a message to the buffer."""
        # Parse the JSON log message
        record = json.loads(message)

        # try to get the event field, if not present, fallback to msg or text or empty string
        log_entry = record.get("event", record.get("msg", record.get("text", "")))
        timestamp = record.get("timestamp", 0)

        # Convert timestamp to milliseconds
        if isinstance(timestamp, str):
            # Parse ISO format timestamp
            dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            epoch = int(dt.timestamp() * 1000)
        else:
            epoch = int(timestamp * 1000)

        # Write to buffer with lock protection
        with self._wlock:
            self.buffer.append((epoch, log_entry))

    def __len__(self) -> int:
        """Get the current size of the buffer."""
        return len(self.buffer)

    def get_after_timestamp(self, timestamp: int, lines: int = 5) -> dict[int, str]:
        """Get log entries after a timestamp."""
        rc = {}

        if lines == 0:
            return rc

        self._rsemaphore.acquire()
        try:
            with self._wlock:
                for ts, log in self.buffer:
                    if lines == 0:
                        break

                    if ts >= timestamp and lines > 0:
                        rc[ts] = log
                        lines -= 1
        finally:
            self._rsemaphore.release()

        return rc

    def get_before_timestamp(self, timestamp: int, lines: int = 5) -> dict[int, str]:
        """Get log entries before a timestamp."""
        self._rsemaphore.acquire()
        try:
            with self._wlock:
                as_list = list(self.buffer)
            max_index = -1
            for i, (ts, _) in enumerate(as_list):
                if ts >= timestamp:
                    max_index = i
                    break
            if max_index == -1:
                return dict(as_list[-lines:])
            rc = {}
            start_from = max(max_index - lines, 0)
            for i, (ts, msg) in enumerate(as_list):
                if start_from <= i < max_index:
                    rc[ts] = msg
            return rc
        finally:
            self._rsemaphore.release()

    def get_last_n(self, last_idx: int) -> dict[int, str]:
        rc = {}

        self._rsemaphore.acquire()
        try:
            with self._wlock:
                as_list = list(self.buffer)
                return dict(as_list[-last_idx:])
        finally:
            self._rsemaphore.release()

        return rc
