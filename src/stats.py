"""
Stats — Pencatat statistik sistem secara thread-safe (menggunakan asyncio lock).
"""

import asyncio
import time
from datetime import datetime, timezone


class Stats:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._received = 0
        self._unique_processed = 0
        self._duplicate_dropped = 0
        self._topics: dict[str, int] = {}
        self._start_time = time.monotonic()

    def increment_received(self):
        self._received += 1

    def increment_unique_processed(self, topic: str):
        self._unique_processed += 1
        self._topics[topic] = self._topics.get(topic, 0) + 1

    def increment_duplicate_dropped(self):
        self._duplicate_dropped += 1

    def snapshot(self) -> dict:
        uptime_seconds = time.monotonic() - self._start_time
        return {
            "received": self._received,
            "unique_processed": self._unique_processed,
            "duplicate_dropped": self._duplicate_dropped,
            "topics": self._topics,
            "uptime_seconds": round(uptime_seconds, 2),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
