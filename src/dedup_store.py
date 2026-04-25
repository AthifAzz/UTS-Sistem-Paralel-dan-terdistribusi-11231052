"""
DedupStore — Persistent deduplication store menggunakan SQLite (aiosqlite).
Tahan restart: setelah container restart, event yang sudah diproses tidak diproses ulang.
"""

import logging
import os
from typing import Optional

import aiosqlite

logger = logging.getLogger("dedup_store")


class DedupStore:
    """
    Menyimpan set (topic, event_id) yang sudah diproses.
    Menggunakan SQLite agar persisten setelah restart container.
    Operasi is_duplicate dan mark_processed bersifat atomic (INSERT OR IGNORE).
    """

    def __init__(self, db_path: str = "/app/data/dedup.db"):
        self.db_path = db_path
        self._db: Optional[aiosqlite.Connection] = None

    async def initialize(self):
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        self._db = await aiosqlite.connect(self.db_path)
        # WAL mode: lebih cepat untuk concurrent read/write
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.execute("""
            CREATE TABLE IF NOT EXISTS processed_events (
                topic       TEXT NOT NULL,
                event_id    TEXT NOT NULL,
                source      TEXT,
                ts_received TEXT,
                payload_preview TEXT,
                PRIMARY KEY (topic, event_id)
            )
        """)
        await self._db.execute("""
            CREATE INDEX IF NOT EXISTS idx_topic ON processed_events(topic)
        """)
        await self._db.commit()
        count = await self._count()
        logger.info(f"DedupStore initialized. DB={self.db_path}, existing records={count}")

    async def _count(self) -> int:
        async with self._db.execute("SELECT COUNT(*) FROM processed_events") as cur:
            row = await cur.fetchone()
            return row[0] if row else 0

    async def is_duplicate(self, key: tuple[str, str]) -> bool:
        """Kembalikan True jika (topic, event_id) sudah ada di store."""
        topic, event_id = key
        async with self._db.execute(
            "SELECT 1 FROM processed_events WHERE topic=? AND event_id=? LIMIT 1",
            (topic, event_id),
        ) as cur:
            return await cur.fetchone() is not None

    async def mark_processed(self, event) -> bool:
        """
        Coba INSERT event ke store.
        Kembalikan True jika berhasil (event baru), False jika sudah ada (duplikat).
        Atomic: INSERT OR IGNORE memastikan race condition tidak menyebabkan double-processing.
        """
        import json
        from datetime import datetime, timezone

        payload_preview = json.dumps(event.payload)[:200]
        try:
            async with self._db.execute(
                """
                INSERT OR IGNORE INTO processed_events
                    (topic, event_id, source, ts_received, payload_preview)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    event.topic,
                    event.event_id,
                    event.source,
                    datetime.now(timezone.utc).isoformat(),
                    payload_preview,
                ),
            ) as cur:
                inserted = cur.rowcount
            await self._db.commit()
            return inserted > 0
        except Exception as e:
            logger.error(f"DedupStore.mark_processed error: {e}")
            await self._db.rollback()
            return False

    async def list_processed(self, topic: Optional[str] = None) -> list[dict]:
        """Kembalikan daftar event yang telah diproses, opsional filter by topic."""
        if topic:
            async with self._db.execute(
                "SELECT topic, event_id, source, ts_received FROM processed_events WHERE topic=? ORDER BY ts_received DESC",
                (topic,),
            ) as cur:
                rows = await cur.fetchall()
        else:
            async with self._db.execute(
                "SELECT topic, event_id, source, ts_received FROM processed_events ORDER BY ts_received DESC LIMIT 10000"
            ) as cur:
                rows = await cur.fetchall()

        return [
            {"topic": r[0], "event_id": r[1], "source": r[2], "ts_received": r[3]}
            for r in rows
        ]

    async def list_topics(self) -> list[str]:
        async with self._db.execute(
            "SELECT DISTINCT topic FROM processed_events ORDER BY topic"
        ) as cur:
            rows = await cur.fetchall()
        return [r[0] for r in rows]

    async def close(self):
        if self._db:
            await self._db.close()
            logger.info("DedupStore closed.")
