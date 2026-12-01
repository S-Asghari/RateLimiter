from collections import deque
from dataclasses import dataclass
import threading
import time


@dataclass(eq=False)  # compare entries by identity, not by field values
class ClientDetails:
    queue: deque
    lock: threading.Lock


class RateLimiter:
    def __init__(self, max_requests: int, window_seconds: float):
        if max_requests < 0:
            raise ValueError("max_requests cannot be negative.")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive.")
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.client_details: dict[str, ClientDetails] = {}
        self.client_creation_lock = threading.Lock()

    def _get_or_create(self, client_id: str) -> ClientDetails:
        details = self.client_details.get(client_id)
        if details is None:
            with self.client_creation_lock:
                details = self.client_details.get(client_id)  # double check
                if details is None:
                    details = ClientDetails(deque(), threading.Lock())
                    self.client_details[client_id] = details
        return details

    def allow(self, client_id: str) -> bool:
        while True:
            details = self._get_or_create(client_id)
            with details.lock:
                # Entry was deleted or replaced while we waited: release and retry.
                if details is not self.client_details.get(client_id):
                    continue
                now = time.monotonic()
                queue = details.queue
                if len(queue) >= self.max_requests:
                    while queue and now - queue[0] > self.window_seconds:
                        queue.popleft()
                if len(queue) < self.max_requests:
                    queue.append(now)
                    return True
                return False

    def cleanup(self) -> None:
        """Assumes a single cleanup thread at a time."""
        now = time.monotonic()
        with self.client_creation_lock:
            client_ids = list(self.client_details)  # snapshot, no insert mid-copy

        for client_id in client_ids:
            details = self.client_details.get(client_id)
            if details is None:
                continue
            with details.lock:  # blocks appends between our check and the delete
                queue = details.queue
                if not queue or now - queue[-1] > self.window_seconds:
                    with self.client_creation_lock:
                        if self.client_details.get(client_id) is details:
                            del self.client_details[client_id]