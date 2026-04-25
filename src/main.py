"""
Pub-Sub Log Aggregator dengan Idempotent Consumer dan Deduplication
UTS Sistem Terdistribusi dan Parallel
"""

import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, field_validator

from .dedup_store import DedupStore
from .consumer import Consumer
from .stats import Stats

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("aggregator")

# ─── Models ──────────────────────────────────────────────────────────────────

class Event(BaseModel):
    topic: str = Field(..., min_length=1, max_length=128)
    event_id: str = Field(..., min_length=1, max_length=256)
    timestamp: str = Field(..., description="ISO8601 datetime string")
    source: str = Field(..., min_length=1)
    payload: dict = Field(default_factory=dict)

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v):
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError:
            raise ValueError("timestamp must be ISO8601 format")
        return v

    @field_validator("event_id")
    @classmethod
    def validate_event_id(cls, v):
        if not v.strip():
            raise ValueError("event_id cannot be blank")
        return v.strip()


class PublishRequest(BaseModel):
    events: list[Event] = Field(..., min_length=1, max_length=1000)


class PublishResponse(BaseModel):
    received: int
    queued: int
    duplicates_rejected: int


# ─── App Lifespan ─────────────────────────────────────────────────────────────

dedup_store: DedupStore = None
consumer: Consumer = None
stats: Stats = None
event_queue: asyncio.Queue = None
consumer_task: asyncio.Task = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global dedup_store, consumer, stats, event_queue, consumer_task

    logger.info("Starting Pub-Sub Log Aggregator...")
    stats = Stats()
    dedup_store = DedupStore(db_path="/app/data/dedup.db")
    await dedup_store.initialize()
    event_queue = asyncio.Queue(maxsize=100_000)
    consumer = Consumer(queue=event_queue, dedup_store=dedup_store, stats=stats)
    consumer_task = asyncio.create_task(consumer.run())
    logger.info("Aggregator ready.")

    yield

    logger.info("Shutting down...")
    consumer_task.cancel()
    try:
        await consumer_task
    except asyncio.CancelledError:
        pass
    await dedup_store.close()
    logger.info("Shutdown complete.")


app = FastAPI(
    title="Pub-Sub Log Aggregator",
    description="Idempotent consumer with deduplication",
    version="1.0.0",
    lifespan=lifespan,
)


# ─── Endpoints ────────────────────────────────────────────────────────────────

@app.post("/publish", response_model=PublishResponse)
async def publish(req: PublishRequest):
    """
    Menerima batch atau single event; validasi skema dilakukan oleh Pydantic.
    Publisher dapat mengirim event yang sama berkali-kali (at-least-once delivery).
    Deduplication dilakukan oleh consumer berdasarkan (topic, event_id).
    """
    queued = 0
    duplicates_rejected = 0

    for event in req.events:
        stats.increment_received()
        # Pre-filter: cek dedup sebelum masuk queue agar queue tidak membengkak
        key = (event.topic, event.event_id)
        if await dedup_store.is_duplicate(key):
            duplicates_rejected += 1
            stats.increment_duplicate_dropped()
            logger.info(f"[PRE-FILTER] Duplicate dropped: topic={event.topic} event_id={event.event_id}")
            continue
        try:
            event_queue.put_nowait(event)
            queued += 1
        except asyncio.QueueFull:
            raise HTTPException(status_code=503, detail="Queue penuh, coba lagi nanti.")

    return PublishResponse(
        received=len(req.events),
        queued=queued,
        duplicates_rejected=duplicates_rejected,
    )


@app.get("/events")
async def get_events(topic: str | None = None):
    """
    Mengembalikan daftar event unik yang telah diproses.
    Opsional: filter berdasarkan topic.
    """
    events = await dedup_store.list_processed(topic=topic)
    return {"events": events, "count": len(events)}


@app.get("/stats")
async def get_stats():
    """
    Menampilkan statistik sistem: received, unique_processed, duplicate_dropped, topics, uptime.
    """
    return stats.snapshot()


@app.get("/health")
async def health():
    return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}
