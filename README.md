# UTS Pub-Sub Log Aggregator

> Layanan log aggregator berbasis Pub-Sub dengan idempotent consumer dan deduplication.  
> Semua komponen berjalan lokal dalam container Docker.

## Fitur

- `POST /publish` — terima batch event, validasi skema, dedup pre-filter
- `GET /events?topic=...` — daftar event unik yang diproses
- `GET /stats` — statistik: received, unique_processed, duplicate_dropped, topics, uptime
- `GET /health` — health check
- Dedup store persisten (SQLite WAL) — tahan restart container
- Idempotent consumer via `asyncio.Queue`
- Unit tests (pytest) — 8+ test cases
- Docker Compose (bonus) — publisher dan aggregator sebagai service terpisah

## Asumsi

- Semua komponen berjalan lokal dalam container; tidak ada layanan eksternal.
- At-least-once delivery disimulasikan oleh publisher (mengirim duplikat ~20%).
- Total ordering tidak diperlukan untuk use case ini (lihat `report.md` T5).
- Dedup key: `(topic, event_id)` — kombinasi unik per domain.

## Build & Run

### Docker (Wajib)

```bash
# Build image
docker build -t uts-aggregator .

# Run container (dengan volume untuk persistensi dedup store)
docker run -p 8080:8080 -v uts-dedup-data:/app/data uts-aggregator
```

### Docker Compose (Bonus +10%)

```bash
# Jalankan aggregator + publisher sebagai service terpisah
docker compose up --build
```

### Test Manual

```bash
# Health check
curl http://localhost:8080/health

# Publish single event
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "events": [{
      "topic": "user.login",
      "event_id": "evt-001",
      "timestamp": "2024-01-01T00:00:00Z",
      "source": "web-app",
      "payload": {"user_id": 42}
    }]
  }'

# Publish duplikat (harus di-drop)
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "events": [{
      "topic": "user.login",
      "event_id": "evt-001",
      "timestamp": "2024-01-01T00:00:01Z",
      "source": "web-app",
      "payload": {"user_id": 42}
    }]
  }'

# Lihat event yang diproses
curl http://localhost:8080/events?topic=user.login

# Statistik
curl http://localhost:8080/stats
```

### Unit Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

## Struktur Project

```
uts-aggregator/
├── src/
│   ├── main.py          # FastAPI app, endpoint, lifespan
│   ├── consumer.py      # Idempotent async consumer
│   ├── dedup_store.py   # SQLite-based dedup store
│   └── stats.py         # Statistik sistem
├── tests/
│   └── test_aggregator.py  # 8+ unit tests
├── publisher.py         # Publisher demo (juga untuk Docker Compose)
├── Dockerfile           # python:3.11-slim, non-root user
├── docker-compose.yml   # Bonus: publisher + aggregator terpisah
├── requirements.txt
├── conftest.py
├── pytest.ini
└── report.md            # Laporan teori T1-T8
```

## Endpoint Summary

| Method | Path | Deskripsi |
|--------|------|-----------|
| POST | `/publish` | Kirim batch/single event |
| GET | `/events` | Daftar event unik (filter: `?topic=`) |
| GET | `/stats` | Statistik sistem |
| GET | `/health` | Health check |

## Event Schema

```json
{
  "topic": "string",
  "event_id": "string-unik",
  "timestamp": "ISO8601",
  "source": "string",
  "payload": { "...": "..." }
}
```
