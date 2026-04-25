"""
Consumer — Idempotent subscriber yang memproses event dari asyncio.Queue.
Deduplication dilakukan berdasarkan (topic, event_id) via DedupStore.
"""

import asyncio
import logging

logger = logging.getLogger("consumer")


class Consumer:
    """
    Consumer membaca event dari internal asyncio.Queue secara async.
    Setiap event dicek ke DedupStore sebelum diproses.
    Jika duplikat → drop + log. Jika baru → proses + tandai di store.
    """

    def __init__(self, queue: asyncio.Queue, dedup_store, stats):
        self.queue = queue
        self.dedup_store = dedup_store
        self.stats = stats
        self._running = True

    async def run(self):
        logger.info("Consumer started. Listening for events...")
        while self._running:
            try:
                event = await asyncio.wait_for(self.queue.get(), timeout=1.0)
                await self._process(event)
                self.queue.task_done()
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                logger.info("Consumer cancelled.")
                break
            except Exception as e:
                logger.error(f"Consumer error: {e}", exc_info=True)

    async def _process(self, event):
        """
        Proses event dengan idempotency check.
        mark_processed() bersifat atomic (INSERT OR IGNORE) untuk menghindari
        race condition jika consumer dijalankan secara paralel.
        """
        key = (event.topic, event.event_id)
        is_new = await self.dedup_store.mark_processed(event)

        if not is_new:
            # Duplikat terdeteksi di consumer level (bisa terjadi jika pre-filter dilewati)
            self.stats.increment_duplicate_dropped()
            logger.warning(
                f"[CONSUMER] Duplicate detected and dropped: "
                f"topic={event.topic} event_id={event.event_id}"
            )
            return

        # Event baru — proses
        self.stats.increment_unique_processed(event.topic)
        logger.info(
            f"[CONSUMER] Processed: topic={event.topic} event_id={event.event_id} "
            f"source={event.source} ts={event.timestamp}"
        )
        # Di sini bisa ditambah logika downstream (misal: simpan ke DB lain, kirim notifikasi, dll.)

    def stop(self):
        self._running = False
