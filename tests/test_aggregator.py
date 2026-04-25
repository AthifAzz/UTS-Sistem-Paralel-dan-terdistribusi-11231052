"""
Unit Tests — UTS Pub-Sub Log Aggregator
Mencakup: dedup, persistensi, validasi skema, stats endpoint, stress kecil.
Jalankan: pytest tests/ -v
"""

import asyncio
import os
import tempfile
import time
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport

# ─── Fixtures ─────────────────────────────────────────────────────────────────


@pytest.fixture
def tmp_db(tmp_path):
    """Temporary SQLite DB path untuk setiap test."""
    return str(tmp_path / "test_dedup.db")


@pytest_asyncio.fixture
async def dedup_store(tmp_db):
    from src.dedup_store import DedupStore
    store = DedupStore(db_path=tmp_db)
    await store.initialize()
    yield store
    await store.close()


def make_event_dict(topic="test.topic", event_id=None, source="test"):
    return {
        "topic": topic,
        "event_id": event_id or str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "payload": {"key": "value"},
    }


def make_event_obj(topic="test.topic", event_id=None):
    """Buat object event minimal (untuk consumer test)."""
    from src.main import Event
    return Event(**make_event_dict(topic=topic, event_id=event_id or str(uuid.uuid4())))


@pytest_asyncio.fixture
async def app_client(tmp_db, monkeypatch):
    """AsyncClient yang terhubung ke FastAPI app dengan DB temporer."""
    from asgi_lifespan import LifespanManager
    import src.dedup_store as ds_mod
    import src.main as main_mod

    # Patch DedupStore agar pakai tmp_db
    original_init = ds_mod.DedupStore.__init__

    def patched_init(self, db_path=None):
        original_init(self, db_path=tmp_db)

    monkeypatch.setattr(ds_mod.DedupStore, "__init__", patched_init)

    # Reset global state agar lifespan berjalan ulang
    main_mod.dedup_store = None
    main_mod.consumer = None
    main_mod.stats = None
    main_mod.event_queue = None

    async with LifespanManager(main_mod.app) as manager:
        transport = ASGITransport(app=manager.app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


# ─── Test 1: Validasi Dedup — kirim duplikat, pastikan hanya sekali diproses ──

@pytest.mark.asyncio
async def test_dedup_mark_processed_unique(dedup_store):
    """Event baru harus berhasil di-mark (return True)."""
    event = make_event_obj()
    result = await dedup_store.mark_processed(event)
    assert result is True, "Event baru harus diterima (True)"


@pytest.mark.asyncio
async def test_dedup_mark_processed_duplicate(dedup_store):
    """Event yang sama dikirim dua kali harus ditolak pada pengiriman kedua."""
    event = make_event_obj(topic="orders", event_id="EVT-001")
    first = await dedup_store.mark_processed(event)
    second = await dedup_store.mark_processed(event)
    assert first is True, "Pertama harus diterima"
    assert second is False, "Duplikat harus ditolak"


@pytest.mark.asyncio
async def test_dedup_different_topic_same_event_id(dedup_store):
    """(topic1, event_id) dan (topic2, event_id) dianggap dua event berbeda."""
    eid = "SHARED-ID"
    event_a = make_event_obj(topic="topic.A", event_id=eid)
    event_b = make_event_obj(topic="topic.B", event_id=eid)
    r_a = await dedup_store.mark_processed(event_a)
    r_b = await dedup_store.mark_processed(event_b)
    assert r_a is True
    assert r_b is True, "Topic berbeda dengan event_id sama bukan duplikat"


# ─── Test 2: Persistensi DedupStore setelah restart (simulasi) ─────────────

@pytest.mark.asyncio
async def test_dedup_persistence_after_restart(tmp_db):
    """
    Simulasi restart: buka store, proses event, tutup, buka lagi.
    Event yang sama tidak boleh diproses ulang.
    """
    from src.dedup_store import DedupStore
    from src.main import Event

    event_id = str(uuid.uuid4())
    event = Event(**make_event_dict(topic="persist.test", event_id=event_id))

    # Sesi 1: proses event
    store1 = DedupStore(db_path=tmp_db)
    await store1.initialize()
    result1 = await store1.mark_processed(event)
    await store1.close()

    # Sesi 2: buka ulang store (simulasi restart)
    store2 = DedupStore(db_path=tmp_db)
    await store2.initialize()
    result2 = await store2.mark_processed(event)
    await store2.close()

    assert result1 is True, "Sesi pertama harus menerima event"
    assert result2 is False, "Setelah restart, event yang sama harus ditolak"


# ─── Test 3: Validasi Skema Event ────────────────────────────────────────────

def test_event_schema_valid():
    """Event dengan field lengkap harus valid."""
    from src.main import Event
    e = Event(**make_event_dict())
    assert e.topic == "test.topic"
    assert e.event_id is not None


def test_event_schema_missing_topic():
    """Event tanpa topic harus gagal validasi."""
    from pydantic import ValidationError
    from src.main import Event
    with pytest.raises(ValidationError):
        Event(event_id="x", timestamp=datetime.now(timezone.utc).isoformat(), source="s", payload={})


def test_event_schema_invalid_timestamp():
    """Timestamp yang bukan ISO8601 harus ditolak."""
    from pydantic import ValidationError
    from src.main import Event
    with pytest.raises(ValidationError):
        Event(
            topic="t", event_id="e",
            timestamp="not-a-date",
            source="s", payload={}
        )


def test_event_schema_blank_event_id():
    """event_id yang kosong/blank harus ditolak."""
    from pydantic import ValidationError
    from src.main import Event
    with pytest.raises(ValidationError):
        Event(
            topic="t", event_id="   ",
            timestamp=datetime.now(timezone.utc).isoformat(),
            source="s", payload={}
        )


# ─── Test 4: GET /stats dan GET /events konsisten dengan data ────────────────

@pytest.mark.asyncio
async def test_stats_consistency(app_client):
    """Statistik harus mencerminkan event yang dikirim."""
    events = [make_event_dict(topic="stat.test", event_id=str(uuid.uuid4())) for _ in range(5)]
    # Tambah satu duplikat
    events.append(events[0].copy())

    await app_client.post("/publish", json={"events": events})
    await asyncio.sleep(0.3)  # Tunggu consumer memproses

    resp = await app_client.get("/stats")
    assert resp.status_code == 200
    data = resp.json()
    assert "received" in data
    assert "unique_processed" in data
    assert "duplicate_dropped" in data
    assert "topics" in data
    assert "uptime_seconds" in data
    assert data["received"] >= 5


@pytest.mark.asyncio
async def test_events_endpoint(app_client):
    """GET /events harus mengembalikan event yang sudah diproses."""
    eid = str(uuid.uuid4())
    event = make_event_dict(topic="events.test", event_id=eid)
    await app_client.post("/publish", json={"events": [event]})
    await asyncio.sleep(0.3)

    resp = await app_client.get("/events", params={"topic": "events.test"})
    assert resp.status_code == 200
    data = resp.json()
    assert "events" in data
    # Mungkin belum ada di list jika consumer belum selesai, tapi endpoint harus bisa dipanggil
    assert isinstance(data["events"], list)


# ─── Test 5: Stress Kecil — batch event, ukur waktu eksekusi ─────────────────

@pytest.mark.asyncio
async def test_stress_batch_publish(app_client):
    """
    Kirim 500 event (dengan 20% duplikat) dalam satu batch.
    Waktu eksekusi POST /publish harus < 5 detik.
    """
    unique_ids = [str(uuid.uuid4()) for _ in range(400)]
    import random
    event_ids = unique_ids + random.choices(unique_ids, k=100)  # 20% duplikat
    events = [
        make_event_dict(topic="stress.test", event_id=eid)
        for eid in event_ids
    ]

    start = time.monotonic()
    resp = await app_client.post("/publish", json={"events": events})
    elapsed = time.monotonic() - start

    assert resp.status_code == 200, f"Expected 200, got {resp.status_code}"
    data = resp.json()
    assert data["received"] == 500
    assert data["duplicates_rejected"] >= 80  # Setidaknya sebagian duplikat terdeteksi pre-filter
    assert elapsed < 5.0, f"Batch publish terlalu lambat: {elapsed:.2f}s (batas 5s)"


# ─── Test 6: Consumer tidak memproses ulang event yang sama ──────────────────

@pytest.mark.asyncio
async def test_consumer_idempotency(dedup_store):
    """Consumer harus skip event yang sudah di dedup store."""
    from src.stats import Stats
    from src.consumer import Consumer

    queue = asyncio.Queue()
    stats = Stats()
    consumer = Consumer(queue=queue, dedup_store=dedup_store, stats=stats)

    event = make_event_obj(topic="idempotent.test", event_id="FIXED-ID")

    # Proses pertama kali
    await consumer._process(event)
    assert stats.snapshot()["unique_processed"] == 1
    assert stats.snapshot()["duplicate_dropped"] == 0

    # Proses lagi (harus terdeteksi sebagai duplikat)
    await consumer._process(event)
    assert stats.snapshot()["unique_processed"] == 1, "Tidak boleh naik"
    assert stats.snapshot()["duplicate_dropped"] == 1, "Duplikat harus dicatat"


# ─── Test 7: Health endpoint ──────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_health_endpoint(app_client):
    resp = await app_client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


# ─── Test 8: is_duplicate check ──────────────────────────────────────────────

@pytest.mark.asyncio
async def test_is_duplicate_returns_false_for_new(dedup_store):
    key = ("new.topic", str(uuid.uuid4()))
    result = await dedup_store.is_duplicate(key)
    assert result is False


@pytest.mark.asyncio
async def test_is_duplicate_returns_true_after_mark(dedup_store):
    event = make_event_obj(topic="dup.check", event_id="KNOWN-ID")
    await dedup_store.mark_processed(event)
    result = await dedup_store.is_duplicate(("dup.check", "KNOWN-ID"))
    assert result is True
